"""实时服务层：昵称占位、令牌签发与校验、热消息窗口读写、刷屏判定、在线集合与心跳。

职责边界（架构硬性约束 A1/A2）：
- 只操作 Redis，不落库、不做历史分页（落库归持久服务层与归档机制）。
- 一切"判断加写入"均用单条原子命令完成（SADD / SET NX EX / LPUSH+LTRIM pipeline）。
"""

import hashlib
import json
import time
import uuid

from redis.exceptions import RedisError

from src.config import config
from src.db.redis_pool import get_redis
from src.services import keys


# ------------------------------------------------------------------
# 昵称占位（F1）：SADD 返回 1 即占用成功，单命令完成"判断+写入"
# ------------------------------------------------------------------
def occupy_nickname(nickname: str) -> bool:
    """原子占位昵称。True=占位成功；False=已被占用。"""
    r = get_redis()
    return r.sadd(keys.NAMES_SET, nickname) == 1


def release_nickname(nickname: str) -> None:
    """占位回滚（例如账号落库失败时）。"""
    get_redis().srem(keys.NAMES_SET, nickname)


def nickname_taken(nickname: str) -> bool:
    """查询昵称是否已被占用（不写操作，纯查询）。"""
    return get_redis().sismember(keys.NAMES_SET, nickname)


# ------------------------------------------------------------------
# 会话令牌（F2）：签发与校验均为单命令；30 分钟无操作过期
# ------------------------------------------------------------------
def issue_token(nickname: str) -> str:
    """签发令牌：SET key value EX ttl NX（原子）。"""
    r = get_redis()
    token = uuid.uuid4().hex
    ok = r.set(keys.token_key(token), nickname, ex=config.SESSION_TTL, nx=True)
    if not ok:  # 概率极低的碰撞，重签一次
        token = uuid.uuid4().hex
        r.set(keys.token_key(token), nickname, ex=config.SESSION_TTL, nx=True)
    return token


def validate_token(token: str) -> str | None:
    """校验令牌并滑动续期：GET + EXPIRE。返回昵称，失效返回 None。"""
    if not token:
        return None
    r = get_redis()
    nickname = r.get(keys.token_key(token))
    if nickname is None:
        return None
    r.expire(keys.token_key(token), config.SESSION_TTL)
    return nickname


def revoke_token(token: str) -> None:
    """注销会话令牌（用户主动登出时调用）。"""
    get_redis().delete(keys.token_key(token))


# ------------------------------------------------------------------
# 刷屏判定（F4）：同一昵称 120 秒内重复内容被拒
# SET NX EX 单命令完成"存在性判定与写入合一"，剩余秒数由 TTL 取得
# ------------------------------------------------------------------
def check_duplicate_content(nickname: str, content: str) -> tuple[bool, int]:
    """返回 (是否放行, 剩余秒数)。"""
    r = get_redis()
    digest = hashlib.md5(content.encode("utf-8")).hexdigest()[:16]
    k = keys.limit_key(nickname, digest)
    placed = r.set(k, "1", ex=config.DUP_CONTENT_TTL, nx=True)
    if placed:
        return True, 0
    return False, max(r.ttl(k), 1)


# ------------------------------------------------------------------
# 热消息窗口（F3/F7）：LPUSH+LTRIM 控长 200；写后异步落库（Write-Behind）
# ------------------------------------------------------------------
def make_message(nickname: str, content: str) -> dict:
    """构造消息体：幂等键与 MySQL 唯一索引共用同一值。"""
    return {
        "key": uuid.uuid4().hex,          # 幂等键
        "nick": nickname,
        "content": content,
        "ts": int(time.time() * 1000),    # 毫秒时间戳
    }


def push_hot_message(message: dict) -> None:
    """写热窗口 + 写归档队列（同一 pipeline 原子提交）。

    Write-Behind：请求只写 Redis 即返回成功，归档由后台 worker 批量落 MySQL。
    """
    r = get_redis()
    payload = json.dumps(message, ensure_ascii=False)
    pipe = r.pipeline(transaction=True)
    pipe.lpush(keys.HOT_LIST, payload)
    pipe.ltrim(keys.HOT_LIST, 0, config.HOT_WINDOW_SIZE - 1)
    pipe.lpush(keys.PENDING_LIST, payload)
    pipe.execute()


def get_hot_messages(count: int = 20) -> list[dict]:
    """读热窗口：LRANGE 取最近 count 条（新→旧）。"""
    r = get_redis()
    raw = r.lrange(keys.HOT_LIST, 0, count - 1)
    return [json.loads(x) for x in raw]


def hot_window_length() -> int:
    """热窗口当前消息数量（用于容量判定 F7）。"""
    return get_redis().llen(keys.HOT_LIST)


# ------------------------------------------------------------------
# 在线集合与心跳（F5）
# ------------------------------------------------------------------
def go_online(nickname: str) -> None:
    """加入在线集合 + 初始化活跃时间（pipeline 原子提交）。"""
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.sadd(keys.ONLINE_SET, nickname)
    pipe.hset(keys.ACTIVE_HASH, nickname, int(time.time()))
    pipe.execute()


def heartbeat(nickname: str) -> None:
    """更新活跃时间戳（前端每 60 秒调用一次）。"""
    get_redis().hset(keys.ACTIVE_HASH, nickname, int(time.time()))


def go_offline(nickname: str) -> None:
    """从在线集合移除 + 清活跃时间（pipeline 原子提交）。"""
    r = get_redis()
    pipe = r.pipeline(transaction=True)
    pipe.srem(keys.ONLINE_SET, nickname)
    pipe.hdel(keys.ACTIVE_HASH, nickname)
    pipe.execute()


def online_members() -> list[str]:
    """返回在线昵称列表（字母序）。"""
    return sorted(get_redis().smembers(keys.ONLINE_SET))


def online_count() -> int:
    """在线用户数。"""
    return get_redis().scard(keys.ONLINE_SET)


def cleanup_offline_users(timeout: int | None = None) -> list[str]:
    """定时清理：超过 timeout 秒无活动的用户判定离线（登出场景之外的兜底）。"""
    timeout = timeout or config.ONLINE_TIMEOUT
    r = get_redis()
    now = int(time.time())
    removed: list[str] = []
    for nickname, last_active in r.hgetall(keys.ACTIVE_HASH).items():
        try:
            stale = now - int(last_active)
        except (TypeError, ValueError):
            stale = timeout + 1
        if stale >= timeout:
            go_offline(nickname)
            removed.append(nickname)
    return removed
