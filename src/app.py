"""视图层（Flask）：页面渲染、Cookie 下发与读取、表单校验提示。

架构硬性约束 A1：视图层不出现任何存储客户端调用，所有读写经由服务层。
启动方式：python -m src.app
"""

import threading

from flask import Flask, jsonify, make_response, redirect, render_template, request, url_for
import pymysql

from src.config import config
from src.db import mysql_pool
from src.services import keys, persistent, realtime
from src.services.archiver import run_worker

app = Flask(__name__)
app.config["SECRET_KEY"] = config.SECRET_KEY

COOKIE_TOKEN = "chat_token"


# ------------------------------------------------------------------
# 后台线程：归档 worker（Write-Behind）与在线超时清理
# ------------------------------------------------------------------
def start_background_workers() -> None:
    """Flask 进程启动时拉起两个守护线程。

    1. archiver：轮询 chat:pending 队列，批量写 MySQL（Write-Behind 核心）
    2. online-cleanup：每 60 秒扫描活跃时间戳，超过 ONLINE_TIMEOUT 秒无活动
       的用户自动踢下线（F5 兜底机制，防止浏览器直接关导致在线集合残留）
    """
    # Write-Behind 归档 worker：独立线程运行，不阻塞 Flask 请求
    threading.Thread(target=run_worker, name="archiver", daemon=True).start()

    def cleanup_loop() -> None:
        """在线超时兜底：心跳丢失 10 分钟的用户从在线集合清除。"""
        import time

        while True:
            try:
                realtime.cleanup_offline_users()
            except Exception:
                pass  # Redis 抖动不影响主进程
            time.sleep(60)

    threading.Thread(target=cleanup_loop, name="online-cleanup", daemon=True).start()


def _current_nickname() -> tuple[str | None, str | None]:
    """读取 Cookie 令牌并校验，返回 (昵称, 令牌)。"""
    token = request.cookies.get(COOKIE_TOKEN)
    nickname = realtime.validate_token(token)
    return (nickname, token) if nickname else (None, None)


# ------------------------------------------------------------------
# 登录 / 登出
# ------------------------------------------------------------------
@app.route("/")
def index():
    nickname, _ = _current_nickname()
    if nickname:
        return redirect(url_for("chat"))
    return render_template("login.html", error=None)


@app.route("/login", methods=["POST"])
def login():
    """F1 昵称登录：1-32 位字符；重复昵称拒绝并提示。

    故障分支：MySQL 不可用时降级放行（仅实时聊天，历史消息暂不可查）。
    """
    nickname = (request.form.get("nickname") or "").strip()
    if not nickname or len(nickname) > 32:
        return render_template("login.html", error="昵称需为 1 至 32 位字符")

    # 原子占位：SADD 单命令完成"判断+写入"，并发下仅一次成功
    if not realtime.occupy_nickname(nickname):
        return render_template("login.html", error="该昵称已被占用，请换一个昵称")

    degrade = False
    try:
        persistent.upsert_account(nickname)      # 账号落库（唯一性最终裁决）
        persistent.record_audit(nickname, "login", request.remote_addr or "-")
    except pymysql.err.OperationalError:
        degrade = True                            # MySQL 不可用：降级放行
    except Exception:
        realtime.release_nickname(nickname)       # 落库失败回滚占位
        return render_template("login.html", error="服务暂不可用，请稍后再试")

    token = realtime.issue_token(nickname)
    realtime.go_online(nickname)

    resp = make_response(redirect(url_for("chat")))
    resp.set_cookie(COOKIE_TOKEN, token, max_age=config.SESSION_TTL,
                    httponly=True, samesite="Lax")
    if degrade:
        resp.set_cookie("degrade", "1", max_age=config.SESSION_TTL, httponly=True)
    return resp


@app.route("/logout", methods=["POST"])
def logout():
    """F5 登出：清理令牌、在线状态；审计落库失败不影响登出。"""
    nickname, token = _current_nickname()
    if nickname:
        realtime.go_offline(nickname)
        try:
            persistent.record_audit(nickname, "logout", request.remote_addr or "-")
        except Exception:
            pass
    if token:
        realtime.revoke_token(token)
    resp = make_response(redirect(url_for("index")))
    resp.delete_cookie(COOKIE_TOKEN)
    resp.delete_cookie("degrade")
    return resp


# ------------------------------------------------------------------
# 聊天室页面
# ------------------------------------------------------------------
@app.route("/chat")
def chat():
    """F2 会话保持：令牌失效跳回登录页。"""
    nickname, _ = _current_nickname()
    if not nickname:
        return redirect(url_for("index"))
    return render_template("chat.html", nickname=nickname,
                           degrade=request.cookies.get("degrade") == "1")


# ------------------------------------------------------------------
# JSON 接口
# ------------------------------------------------------------------
@app.route("/api/state")
def api_state():
    """轮询接口：最近 20 条热消息 + 在线列表 + 降级标记（F3/F5）。

    读热消息走旁路缓存（Cache-Aside）：Redis 为空才回源 MySQL，
    回填只写最近 200 条，不把全量历史灌回内存。
    """
    nickname, _ = _current_nickname()
    if not nickname:
        return jsonify({"error": "unauthorized"}), 401

    realtime.heartbeat(nickname)

    messages = realtime.get_hot_messages(20)
    mysql_ok = mysql_pool.mysql_alive()
    if not messages and mysql_ok:
        backfill = persistent.latest_messages(config.HOT_BACKFILL_SIZE)
        if backfill:
            import json as _json

            r = realtime.get_redis()
            pipe = r.pipeline(transaction=False)
            for msg in backfill:
                pipe.lpush(keys.HOT_LIST, _json.dumps(msg, ensure_ascii=False))
            pipe.execute()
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
    """F4 发送与限流：单条不超过 500 字；同一昵称 120 秒内重复内容被拒。

    Write-Behind：请求只写 Redis 即返回成功，归档由后台 worker 异步落库。
    """
    nickname, _ = _current_nickname()
    if not nickname:
        return jsonify({"error": "unauthorized"}), 401

    content = (request.form.get("content") or "").strip()
    if not content:
        return jsonify({"error": "消息不能为空"}), 400
    if len(content) > 500:
        return jsonify({"error": "单条消息不能超过 500 字"}), 400

    allowed, remain = realtime.check_duplicate_content(nickname, content)
    if not allowed:
        return jsonify({"error": "120 秒内不能重复发送相同内容",
                        "remain": remain}), 429

    message = realtime.make_message(nickname, content)
    realtime.push_hot_message(message)
    realtime.heartbeat(nickname)
    return jsonify({"ok": True, "message": message})


@app.route("/api/history")
def api_history():
    """F6 历史翻页：走 MySQL 冷区（缓存不存全量历史），主键游标分页。"""
    nickname, _ = _current_nickname()
    if not nickname:
        return jsonify({"error": "unauthorized"}), 401

    before_raw = request.args.get("before")
    before_id = int(before_raw) if before_raw and before_raw.isdigit() else None
    try:
        page = persistent.fetch_history_page(before_id, page_size=20)
    except pymysql.err.OperationalError:
        return jsonify({"error": "数据库不可用，历史消息暂时无法查询"}), 503
    return jsonify(page)


if __name__ == "__main__":
    # 先启动守护线程（归档 + 在线清理），再拉起 Flask 服务
    # Flask 使用 threaded=True 支持多用户并发请求
    start_background_workers()
    app.run(host=config.FLASK_HOST, port=config.FLASK_PORT, debug=False, threaded=True)
