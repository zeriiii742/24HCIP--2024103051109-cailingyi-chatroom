"""Redis key 命名规范：统一前缀 chat:，全部登记于 docs/architecture.md。

| key                        | 类型   | 用途           | 过期策略        | 能否重建             |
|----------------------------|--------|----------------|-----------------|----------------------|
| chat:names                 | Set    | 昵称占用集合   | 不过期          | 能，从账号表全量重建 |
| chat:token:{token}         | String | 会话令牌       | TTL 30 分钟     | 不能，需重新登录     |
| chat:hotmsg                | List   | 热消息窗口     | 靠裁剪控长      | 能，从消息表最近 200 条重建 |
| chat:pending               | List   | 归档待写队列   | 归档后弹出      | 能，与热窗口同源     |
| chat:archiving             | List   | 归档备份队列   | 归档确认后移除  | 能，与热窗口同源     |
| chat:online                | Set    | 在线集合       | 靠定时清理      | 不能，属易失状态     |
| chat:active                | Hash   | 昵称→最近活跃  | 靠定时清理      | 不能，属易失状态     |
| chat:limit:{昵称}:{摘要}   | String | 刷屏限制标记   | TTL 120 秒      | 不需要               |
"""

KEY_PREFIX = "chat:"

# 昵称占用集合（Set）：SADD 单命令完成"判断+写入"，实现昵称原子去重
NAMES_SET = "chat:names"

# 热消息窗口（List）：LPUSH + LTRIM 控长，最近 200 条
HOT_LIST = "chat:hotmsg"

# 归档队列（List）：写后异步落库的待写消息；archiving 为 RPOPLPUSH 备份队列
PENDING_LIST = "chat:pending"
ARCHIVING_LIST = "chat:archiving"

# 在线集合（Set）与活跃时间映射（Hash）
ONLINE_SET = "chat:online"
ACTIVE_HASH = "chat:active"


def token_key(token: str) -> str:
    """会话令牌（String）：SET ... EX 1800 NX，过期需重新登录。"""
    return f"chat:token:{token}"


def limit_key(nickname: str, content_digest: str) -> str:
    """刷屏限制标记（String）：SET ... NX EX 120，判定与写入合一。"""
    return f"chat:limit:{nickname}:{content_digest}"
