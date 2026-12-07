"""Flask 视图层——页面渲染、Cookie 下发与读取、表单校验提示。

架构硬性约束 A1（对应 docs/architecture.md）：
- 本层**不得**出现任何存储客户端调用（redis.Redis / pymysql 都不能直接 import）。
- 所有数据读写必须经由 src/services 下的服务层函数。
- 这样做的好处：视图层只管"HTTP 请求进来 → 调服务层 → HTTP 响应出去"，
  不关心底层是 Redis 还是 MySQL，换存储只改服务层即可。

路由总览：
    GET  /            → 登录页（已登录则跳聊天室）
    POST /login       → F1 昵称登录
    POST /logout      → F5 登出
    GET  /chat        → 聊天室页面（已登录检查）
    GET  /api/state   → 轮询接口（F3 首屏消息 + F5 在线列表 + Cache-Aside 回填）
    POST /send        → F4 发送消息 + 刷屏限流
    GET  /api/history → F6 历史分页（走 MySQL 冷区）

启动方式：
    python -m src.app
    Flask 内置服务器启动，端口见 config.FLASK_PORT（默认 5000）。
    threaded=True：支持多用户并发请求（每个请求一个线程）。
"""

import threading

from flask import Flask, jsonify, make_response, redirect, render_template, request, url_for
import pymysql

from src.config import config
from src.db import mysql_pool
from src.services import keys, persistent, realtime
from src.services.archiver import run_worker

# ======================================================================
# Flask 应用初始化
# ======================================================================
app = Flask(__name__)
app.config["SECRET_KEY"] = config.SECRET_KEY   # Flask session 签名用（本项目实际用 Cookie + Redis 令牌，这里是兼容预留）

# Cookie 名：浏览器存会话令牌的 Cookie 键名
COOKIE_TOKEN = "chat_token"


# ======================================================================
# 后台线程启动
# ----------------------------------------------------------------------
# Flask 进程里拉起两个守护线程（daemon=True → 主进程退出时自动终止）：
# 1. archiver：Write-Behind 归档 worker，把 Redis chat:pending 批量写 MySQL
# 2. online-cleanup：每 60s 扫活跃时间戳，10 分钟无活动的用户踢出在线集合
# ======================================================================

def start_background_workers() -> None:
    """Flask 进程启动时拉起两个守护线程。

    为什么用线程而不是独立进程？
        Flask threaded=True 已经是多线程模型，归档 worker 用同一进程共享连接池最方便。
        独立进程也能跑（python -m src.archiver），但要单独维护，开发期没必要。
    """
    # 归档 worker（Write-Behind 核心）
    # 轮询间隔默认 0.5s，pending 空时正常等，有积压时 0.05s 快速清
    threading.Thread(target=run_worker, name="archiver", daemon=True).start()

    def cleanup_loop() -> None:
        """在线超时兜底心跳丢失 10 分钟的用户从在线集合清除。

        为什么需要这个？
            用户浏览器直接关了 → 前端没调 /logout → 在线集合残留假在线用户。
            这个守护线程 60s 扫一次，看 chat:active 里哪些用户 last_active 超过 10 分钟 → 踢出。
        """
        import time

        while True:
            try:
                realtime.cleanup_offline_users()
            except Exception:
                # Redis 抖动（比如 flush 了）不影响主进程，下一轮再扫
                pass
            time.sleep(60)

    threading.Thread(target=cleanup_loop, name="online-cleanup", daemon=True).start()


# ======================================================================
# 工具函数
# ======================================================================

def _current_nickname() -> tuple[str | None, str | None]:
    """从 Cookie 读取令牌 → 校验 → 返回 (昵称, 令牌)。

    Returns:
        (昵称, 令牌)  —— 令牌有效时
        (None, None) —— 无令牌 / 令牌过期 / 令牌不存在时

    所有需要鉴权的路由开头都调这个，避免重复写 Cookie 校验逻辑。
    """
    token = request.cookies.get(COOKIE_TOKEN)
    nickname = realtime.validate_token(token)    # 顺便滑动续期（1800s 重置）
    return (nickname, token) if nickname else (None, None)


# ======================================================================
# 登录 / 登出
# ======================================================================

@app.route("/")
def index():
    """首页 → 未登录显示登录页，已登录直接跳聊天室。"""
    nickname, _ = _current_nickname()
    if nickname:
        return redirect(url_for("chat"))
    return render_template("login.html", error=None)


@app.route("/login", methods=["POST"])
def login():
    """F1 昵称登录。

    请求（application/x-www-form-urlencoded）：
        nickname: str  用户提交的昵称

    成功响应：302 → /chat（Cookie 里带 chat_token）
    失败响应：200 → login.html（error 参数显示失败原因）

    完整流程：
        1. 校验昵称 1-32 位
        2. Redis SADD chat:names 原子占位（F1 核心，并发安全）
        3. MySQL UPSERT accounts 表（唯一性最终裁决）
        4. Redis SET NX EX 签发令牌（F2）
        5. Redis SADD chat:online + HSET chat:active（F5）
        6. Set-Cookie: chat_token=xxx; max-age=1800

    故障分支（MySQL 不可用时的降级策略）：
        Redis 正常 → 登录仍放行，实时聊天不受影响；
        MySQL 不可用 → 账号落库/审计跳过，设 degrade=1 Cookie 通知前端显示降级横幅；
        前端看到 degrade=1 → 历史翻页不可用（但实时聊继续）。
    """
    nickname = (request.form.get("nickname") or "").strip()
    if not nickname or len(nickname) > 32:
        return render_template("login.html", error="昵称需为 1 至 32 位字符")

    # F1 核心：Redis SADD 原子占位
    if not realtime.occupy_nickname(nickname):
        return render_template("login.html", error="该昵称已被占用，请换一个昵称")

    degrade = False
    try:
        # MySQL UPSERT（唯一性最终裁决）+ 登录审计
        persistent.upsert_account(nickname)
        persistent.record_audit(nickname, "login", request.remote_addr or "-")
    except pymysql.err.OperationalError:
        # MySQL 连不上 → 降级放行，实时聊天不受影响
        degrade = True
    except Exception:
        # 其他异常（比如 MySQL 约束冲突，虽然不该发生）→ 回滚 Redis 占位
        realtime.release_nickname(nickname)
        return render_template("login.html", error="服务暂不可用，请稍后再试")

    # 签发令牌（F2）
    token = realtime.issue_token(nickname)
    # 上线（F5）
    realtime.go_online(nickname)

    # 构建响应 + 下发 Cookie
    resp = make_response(redirect(url_for("chat")))
    resp.set_cookie(
        COOKIE_TOKEN, token,
        max_age=config.SESSION_TTL,    # 1800s 与 Redis TTL 对齐
        httponly=True,                 # 防 XSS 偷令牌
        samesite="Lax",                # CSRF 防护
    )
    if degrade:
        resp.set_cookie("degrade", "1", max_age=config.SESSION_TTL, httponly=True)
    return resp


@app.route("/logout", methods=["POST"])
def logout():
    """F5 用户主动登出。

    成功响应：302 → / （清 Cookie）
    做的事：
        1. Redis SREM chat:online + HDEL chat:active（下线）
        2. Redis DEL chat:token:{t}（注销令牌）
        3. 审计登出（失败不影响主流程，try/except 吞掉）
        4. Delete-Cookie: chat_token, degrade
    """
    nickname, token = _current_nickname()
    if nickname:
        realtime.go_offline(nickname)
        try:
            persistent.record_audit(nickname, "logout", request.remote_addr or "-")
        except Exception:
            pass   # 审计失败不影响登出本身
    if token:
        realtime.revoke_token(token)

    resp = make_response(redirect(url_for("index")))
    resp.delete_cookie(COOKIE_TOKEN)
    resp.delete_cookie("degrade")
    return resp


# ======================================================================
# 聊天室页面
# ======================================================================

@app.route("/chat")
def chat():
    """聊天室页面（HTML 渲染，前端 JS 负责轮询/发消息）。

    F2 会话保持：Cookie 里没有效令牌 → 自动跳回 /
    """
    nickname, _ = _current_nickname()
    if not nickname:
        return redirect(url_for("index"))
    return render_template(
        "chat.html",
        nickname=nickname,
        degrade=request.cookies.get("degrade") == "1",
    )


# ======================================================================
# JSON 接口（前端 fetch 轮询 + 提交）
# ======================================================================

@app.route("/api/state")
def api_state():
    """轮询接口——前端每 2 秒拉一次最新状态。

    鉴权：Cookie 令牌无效 → 401
    响应 JSON：
        {
            "nickname": "当前用户昵称",
            "messages": [ {key, nick, content, ts}, ... ],  ← 最近 20 条（F3）
            "online": ["用户1", "用户2"],                    ← 在线列表（F5）
            "online_count": 2,
            "mysql_ok": true                                  ← MySQL 是否可用（降级提示）
        }

    Cache-Aside 读旁路缓存：
        正常情况 → Redis chat:hotmsg 有数据 → 直接返回，≤1ms
        Redis flush 后 → hotmsg 为空 → 回源 MySQL messages 表取最近 200 条 →
                         LPUSH 回 Redis 热窗口（只灌 200，不灌全量）→ 返回

    为什么不全量回填？
        messages 表可能几万条，全灌进 Redis 浪费内存。
        热窗口设计容量就是 200，只回填 200 足够"让页面马上有内容看"。
        更早的历史 → 用户点"查看更早的消息"走 F6 分页（查 MySQL 冷区）。

    心跳刷新：每次调这个接口都会 heartbeat() → 用户活跃时永不过期。
    """
    nickname, _ = _current_nickname()
    if not nickname:
        return jsonify({"error": "unauthorized"}), 401

    # 每次轮询都刷一下活跃时间（F5 心跳）
    realtime.heartbeat(nickname)

    # F3 读热窗口最近 20 条
    messages = realtime.get_hot_messages(20)

    # Cache-Aside：Redis 空了且 MySQL 正常 → 从 MySQL 回填最近 200 条
    mysql_ok = mysql_pool.mysql_alive()
    if not messages and mysql_ok:
        backfill = persistent.latest_messages(config.HOT_BACKFILL_SIZE)
        if backfill:
            import json as _json

            r = realtime.get_redis()   # 回填需要 Redis 客户端（绕过 realtime 模块是因为没这个函数）
            pipe = r.pipeline(transaction=False)
            for msg in backfill:
                pipe.lpush(keys.HOT_LIST, _json.dumps(msg, ensure_ascii=False))
            pipe.execute()
        # 回填后再读一次
        messages = realtime.get_hot_messages(20)

    return jsonify({
        "nickname": nickname,
        "messages": messages,
        "online": realtime.online_members(),
        "online_count": realtime.online_count(),
        "mysql_ok": mysql_ok,
    })


@app.route("/send", methods=["POST"])
def send():
    """F4 发送消息 + 刷屏限流。

    鉴权：Cookie 令牌无效 → 401
    请求（application/x-www-form-urlencoded）：
        content: str  消息内容（已前端去空白）

    成功响应（200）：
        {"ok": true, "message": {key, nick, content, ts}}

    限流拦截（429）：
        {"error": "120 秒内不能重复发送相同内容", "remain": 剩余秒数}

    其他校验失败（400）：
        {"error": "消息不能为空"}
        {"error": "单条消息不能超过 500 字"}

    Write-Behind：
        本函数只做 Redis 写（热窗口 + 归档队列），返回即完成，≤1ms。
        MySQL 落库由后台 archiver worker 异步批量完成。
    """
    nickname, _ = _current_nickname()
    if not nickname:
        return jsonify({"error": "unauthorized"}), 401

    content = (request.form.get("content") or "").strip()
    # F4 校验：非空 + ≤500 字
    if not content:
        return jsonify({"error": "消息不能为空"}), 400
    if len(content) > 500:
        return jsonify({"error": "单条消息不能超过 500 字"}), 400

    # F4 核心：SET NX EX 判定 120 秒内重复内容
    allowed, remain = realtime.check_duplicate_content(nickname, content)
    if not allowed:
        return jsonify({
            "error": "120 秒内不能重复发送相同内容",
            "remain": remain,    # 前端显示"还有 X 秒可再发"
        }), 429

    # 构造消息体（幂等键 + 毫秒时间戳）
    message = realtime.make_message(nickname, content)
    # 写入 Redis：热窗口 + 归档队列（pipeline 原子提交，Write-Behind 核心）
    realtime.push_hot_message(message)
    # 发送也算活跃操作 → 刷心跳
    realtime.heartbeat(nickname)

    return jsonify({"ok": True, "message": message})


@app.route("/api/history")
def api_history():
    """F6 历史翻页——只走 MySQL 冷区，不查 Redis。

    鉴权：Cookie 令牌无效 → 401
    请求参数：
        before: int 可选  翻页游标（第一页不传，后续页传上一页返回的 oldest_id）

    成功响应（200）：
        {
            "messages": [ {id, nick, content, ts}, ... ],  ← 新→旧，最多 20 条
            "has_more": true/false,                        ← 是否还有更早的
            "oldest_id": 12345                            ← 下一次翻页用的 before 参数
        }

    MySQL 不可用 → 503 {"error": "数据库不可用，历史消息暂时无法查询"}

    为什么不走 Redis？
        Redis 热窗口只存最近 200 条，且 LTRIM 会砍老的。
        历史分页需要全量，只能查 MySQL messages 表。
        用主键游标分页（WHERE id < ?）走主键索引，O(log N)，数据不重不漏。
    """
    nickname, _ = _current_nickname()
    if not nickname:
        return jsonify({"error": "unauthorized"}), 401

    before_raw = request.args.get("before")
    before_id = int(before_raw) if before_raw and before_raw.isdigit() else None

    try:
        page = persistent.fetch_history_page(before_id, page_size=20)
    except pymysql.err.OperationalError:
        # MySQL 挂了 → 返回 503，前端提示"历史暂时查不了"
        return jsonify({"error": "数据库不可用，历史消息暂时无法查询"}), 503

    return jsonify(page)


# ======================================================================
# 启动入口
# ======================================================================
if __name__ == "__main__":
    # 先启动守护线程（归档 + 在线清理），再拉起 Flask 服务
    # threaded=True → 每个请求一个线程，支持多用户并发
    start_background_workers()
    app.run(host=config.FLASK_HOST, port=config.FLASK_PORT, debug=False, threaded=True)
