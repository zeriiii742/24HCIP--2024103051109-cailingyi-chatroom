"""实时服务层——Redis 热区的全部读写操作。

架构硬性约束 A1/A2（对应 docs/architecture.md）：
1. 只操作 Redis，不落库、不做历史分页（落库归 persistent.py + archiver.py）。
2. 一切"判断加写入"必须用单条原子命令完成（SADD / SET NX EX / LPUSH+LTRIM pipeline），
   绝不能拆成"先查后写"的两步，否则并发下会被竞态击穿。
3. 所有 Redis key 统一登记在 src/services/keys.py 与 docs/architecture.md，
   新 key 必须先登记再使用。

本模块覆盖的验收项：
- F1 并发登录（昵称原子占位）
- F2 会话保持（令牌签发/校验/续期）
- F3 首屏 20 条（热窗口读）
- F4 发送限流（刷屏判定）
- F5 在线用户（在线集合 + 心跳 + 超时清理）
- F7 容量控制（热窗口 LPUSH+LTRIM 控长）
- N2 P95 响应（所有操作单命令 ≤1ms）

Redis key 速查（完整清单见 src/services/keys.py）：
    chat:names       Set    昵称占用集合
    chat:token:{t}   String 会话令牌（EX 1800）
    chat:hotmsg      List   热消息窗口（≤200 条）
    chat:pending     List   归档待写队列
    chat:archiving   List   归档备份队列（可靠队列模式）
    chat:online      Set    在线集合
    chat:active      Hash   昵称→最近活跃时间戳
    chat:limit:{n}:{d} String 刷屏限制标记（NX EX 120）
"""

import hashlib
import json
import time
import uuid

from redis.exceptions import RedisError

from src.config import config
from src.db.redis_pool import get_redis
from src.services import keys


# ======================================================================
# F1 昵称占位 —— SADD 原子判定与写入合一
# ----------------------------------------------------------------------
# 为什么用 SADD？
#   Redis Set 天然去重；SADD 返回值=1 表示首次添加成功，=0 表示已存在。
#   单命令完成"判断+写入"，并发 1000 次也只有一次成功，无竞态窗口。
#   如果拆成 SISMEMBER + SADD，并发下两个请求可能同时 SISMEMBER=false，
#   然后都 SADD 成功——竞态击穿。
# ======================================================================

def occupy_nickname(nickname: str) -> bool:
    """原子占位昵称（登录流程的第一道关）。

    Args:
        nickname: 用户提交的昵称（1-32 位，已在视图层校验过）

    Returns:
        True = 占位成功（昵称可用），调用方继续走落库 + 发令牌
        False = 昵称已被占用，视图层应提示换昵称

    原子性保证：Redis SADD 单命令，网络 RTT 一次，并发安全。
    """
    r = get_redis()
    return r.sadd(keys.NAMES_SET, nickname) == 1


def release_nickname(nickname: str) -> None:
    """占位回滚（账号落库失败或 MySQL 不可用时调用）。

    场景：SADD 成功但随后 MySQL INSERT 失败 → 昵称留在 chat:names 里
    没人能用 → 必须 SREM 回滚，否则用户被卡死。
    """
    get_redis().srem(keys.NAMES_SET, nickname)


def nickname_taken(nickname: str) -> bool:
    """查询昵称是否已被占用（纯查询，不写）。

    注意：这个函数仅用于展示/调试，登录流程里不应该先调它再调 occupy_nickname——
    正确做法是直接调 occupy_nickname，靠返回值判断。
    """
    return get_redis().sismember(keys.NAMES_SET, nickname)


# ======================================================================
# F2 会话令牌 —— SET ... NX EX 原子签发，GET + EXPIRE 滑动续期
# ----------------------------------------------------------------------
# 令牌存储结构：key=chat:token:{uuid}, value=nickname, TTL=1800s
# NX=Not eXists：只有 key 不存在时才 SET，保证令牌唯一
# EX=EXpire：同时设置过期秒数，省一条 EXPIRE 命令
# 校验时 GET 取昵称 + EXPIRE 续期（滑动续期，用户活跃则永不过期）
# ======================================================================

def issue_token(nickname: str) -> str:
    """签发新会话令牌。

    Args:
        nickname: 已占位 + 已落库的昵称

    Returns:
        32 位十六进制 UUID（uuid4().hex）作为令牌字符串

    为什么 SET NX？极少概率下 uuid4 碰撞——NX 能兜底保证不覆盖旧令牌。
    为什么 EX 1800？30 分钟无操作自动过期，防止令牌泄漏被长期滥用。
    """
    r = get_redis()
    token = uuid.uuid4().hex
    # SET ... EX 1800 NX：原子地"写入并设过期，仅当不存在时"
    ok = r.set(keys.token_key(token), nickname, ex=config.SESSION_TTL, nx=True)
    if not ok:
        # 极端碰撞才会走到这里，重签一次足够
        token = uuid.uuid4().hex
        r.set(keys.token_key(token), nickname, ex=config.SESSION_TTL, nx=True)
    return token


def validate_token(token: str) -> str | None:
    """校验令牌 + 滑动续期（每次请求都调，活跃用户永不过期）。

    Args:
        token: Cookie 里带的令牌字符串（可能为 None / 过期 / 非法）

    Returns:
        str = 令牌对应的昵称（校验通过）
        None = 令牌无效 / 过期（视图层应跳回登录页）

    性能：GET + EXPIRE 两条命令，pipeline 本可合并但分开更易读；
    实际都是亚毫秒级，对 P95 无影响。
    """
    if not token:
        return None
    r = get_redis()
    nickname = r.get(keys.token_key(token))
    if nickname is None:
        return None
    # 滑动续期：每次用户有操作就把 TTL 重置为 1800s
    r.expire(keys.token_key(token), config.SESSION_TTL)
    return nickname


def revoke_token(token: str) -> None:
    """主动注销令牌（用户点击登出时调用）。"""
    get_redis().delete(keys.token_key(token))


# ======================================================================
# F4 刷屏判定 —— SET NX EX 单命令完成"判定+写入"
# ----------------------------------------------------------------------
# 问题：同一昵称 120 秒内不能发重复内容，否则刷屏。
# 实现：key=chat:limit:{nickname}:{md5前16位}, value=1, TTL=120s
# SET NX EX 的语义：
#   key 不存在 → SET 成功（NX=true 返回 OK）→ 放行
#   key 已存在 → SET 失败（NX 返回 None）→ 拦截，TTL 就是剩余秒数
# TTL 120s 后自动过期，下次可发相同内容。
# ======================================================================

def check_duplicate_content(nickname: str, content: str) -> tuple[bool, int]:
    """刷屏判定：同一昵称 120 秒内重复内容被拒。

    Args:
        nickname: 发送者昵称
        content: 消息内容（已去除首尾空白）

    Returns:
        (bool, int)
        - (True, 0)：放行，这是 120 秒内第一次发这个内容
        - (False, remain)：拦截，remain 是剩余禁止秒数（供前端显示"还有 X 秒可再发"）

    为什么 MD5 前 16 位？完整 32 位也可以，前 16 位冲突概率可忽略，key 更短。
    """
    r = get_redis()
    # 内容摘要：MD5 后取前 16 位（16 字节 hex = 16 字符，碰撞概率极低）
    digest = hashlib.md5(content.encode("utf-8")).hexdigest()[:16]
    k = keys.limit_key(nickname, digest)
    # SET ... NX EX 120：key 不存在才 SET，同时设 120 秒过期
    placed = r.set(k, "1", ex=config.DUP_CONTENT_TTL, nx=True)
    if placed:
        return True, 0  # 放行
    # SET 失败 → key 已存在 → 拦截，返回剩余 TTL
    return False, max(r.ttl(k), 1)


# ======================================================================
# F3/F7 热消息窗口 —— LPUSH + LTRIM 控长，pipeline 原子提交
# ----------------------------------------------------------------------
# 为什么用 List + LPUSH？
#   LPUSH 插入队首（最新消息在前），LRANGE 0 N 直接取最近 N 条，顺序天然正确。
# 为什么用 LTRIM？
#   热窗口只需保留最近 200 条，LTRIM 0 199 把第 201 条及之后的全部砍掉。
#   LPUSH + LTRIM 放在同一个 pipeline 里 → 要么都执行要么都不执行，窗口永不溢出。
# Write-Behind：请求只写 Redis 即返回，归档由后台 worker 异步落库（见 archiver.py）。
# ======================================================================

def make_message(nickname: str, content: str) -> dict:
    """构造消息体——幂等键与 MySQL 唯一索引共用同一值。

    Args:
        nickname: 发送者昵称
        content: 消息内容

    Returns:
        dict 格式：
        {
            "key":    "32位uuid",      ← 幂等键，msg_key 唯一索引用
            "nick":   "昵称",
            "content": "消息内容",
            "ts":     1733567890123   ← 毫秒时间戳（与 MySQL sent_at 对应）
        }
    """
    return {
        "key": uuid.uuid4().hex,
        "nick": nickname,
        "content": content,
        "ts": int(time.time() * 1000),    # 毫秒级，保证时间精度 + 与 MySQL DATETIME(3) 对齐
    }


def push_hot_message(message: dict) -> None:
    """写热窗口 + 写归档队列（pipeline 原子提交，Write-Behind 核心）。

    Args:
        message: make_message() 返回的消息字典

    Pipeline 里做了三件事：
    1. LPUSH chat:hotmsg → 最新消息插到队首
    2. LTRIM chat:hotmsg 0 199 → 窗口控长 200 条（F7 容量约束）
    3. LPUSH chat:pending → 同时写归档待队列，后台 worker 批量落库

    为什么用 LPUSH 而不是 RPUSH？
      LPUSH 使队首 = 最新，LRANGE 0 19 直接得到"最近 20 条"，前端首屏无需反转。
      RPUSH + LRANGE 0 19 得到的是"最早 20 条"，还需要 REVERSE。
    """
    r = get_redis()
    payload = json.dumps(message, ensure_ascii=False)   # JSON 序列化，确保中文不转义
    pipe = r.pipeline(transaction=True)                  # transaction=True → 等效 MULTI/EXEC
    pipe.lpush(keys.HOT_LIST, payload)
    pipe.ltrim(keys.HOT_LIST, 0, config.HOT_WINDOW_SIZE - 1)
    pipe.lpush(keys.PENDING_LIST, payload)
    pipe.execute()


def get_hot_messages(count: int = 20) -> list[dict]:
    """读热窗口最近 count 条消息（新→旧）。

    Args:
        count: 取多少条，默认 20（F3 首屏）。F6 历史翻页不调这个，走 MySQL。

    Returns:
        list[dict]，按时间新→旧排序；空列表表示 Redis 还没数据（此时 api_state 会回源 MySQL 回填）
    """
    r = get_redis()
    raw = r.lrange(keys.HOT_LIST, 0, count - 1)
    return [json.loads(x) for x in raw]


def hot_window_length() -> int:
    """热窗口当前消息数量（用于 F7 容量判定 / 监控）。"""
    return get_redis().llen(keys.HOT_LIST)


# ======================================================================
# F5 在线集合与心跳
# ----------------------------------------------------------------------
# chat:online（Set）：存所有在线昵称，SADD 登录 / SREM 登出 / SMEMBERS 列在线
# chat:active（Hash）：存 昵称→最近活跃时间戳（秒级），用于超时判定
# 心跳：前端每 60s 调 /api/state，后端每次都 HSET chat:active 刷新时间戳
# 超时清理：后台线程每 60s 扫 chat:active，超过 ONLINE_TIMEOUT（10min）的踢出
# ======================================================================

def go_online(nickname: str) -> None:
    """加入在线集合 + 初始化活跃时间（pipeline 原子提交）。"""
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.sadd(keys.ONLINE_SET, nickname)
    pipe.hset(keys.ACTIVE_HASH, nickname, int(time.time()))
    pipe.execute()


def heartbeat(nickname: str) -> None:
    """刷新活跃时间戳（前端每 60 秒调一次 /api/state，后端每次都调这个）。

    作用：防止正常在线用户被 10 分钟超时清理误踢。
    实现：单条 HSET，亚毫秒级。
    """
    get_redis().hset(keys.ACTIVE_HASH, nickname, int(time.time()))


def go_offline(nickname: str) -> None:
    """从在线集合移除 + 清活跃时间（pipeline 原子提交）。

    用户主动点登出时调这个；如果浏览器直接关没走登出，
    10 分钟后 cleanup_offline_users 会兜底清理。
    """
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.srem(keys.ONLINE_SET, nickname)
    pipe.hdel(keys.ACTIVE_HASH, nickname)
    pipe.execute()


def online_members() -> list[str]:
    """返回在线昵称列表（字母序，方便前端稳定渲染）。"""
    return sorted(get_redis().smembers(keys.ONLINE_SET))


def online_count() -> int:
    """在线用户数（SCARD，O(1) 复杂度）。"""
    return get_redis().scard(keys.ONLINE_SET)


def cleanup_offline_users(timeout: int | None = None) -> list[str]:
    """定时清理：超过 timeout 秒无活动的用户判定离线。

    兜底机制——处理浏览器直接关闭、网络断开等没走登出流程的场景。
    Flask 进程里有个守护线程每 60 秒调一次。

    Args:
        timeout: 判定阈值，默认 config.ONLINE_TIMEOUT = 600（10 分钟）

    Returns:
        本次被清理的昵称列表（日志/监控用）

    实现细节：
    - HGETALL 取全量活跃时间戳（在线用户通常不多，哈希很小）
    - 逐个计算 now - last_active，>= timeout 就 go_offline
    - 异常值（非数字）按超时处理，防止脏数据卡死
    """
    timeout = timeout or config.ONLINE_TIMEOUT
    r = get_redis()
    now = int(time.time())
    removed: list[str] = []
    for nickname, last_active in r.hgetall(keys.ACTIVE_HASH).items():
        try:
            stale = now - int(last_active)
        except (TypeError, ValueError):
            stale = timeout + 1   # 脏数据 → 按超时处理
        if stale >= timeout:
            go_offline(nickname)
            removed.append(nickname)
    return removed
