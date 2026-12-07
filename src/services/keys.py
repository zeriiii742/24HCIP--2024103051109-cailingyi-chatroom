"""Redis key 命名规范与构造函数。

设计原则：
1. 统一前缀 chat:，全部登记在 docs/architecture.md，新 key 必须先登记再使用。
2. key 命名反映存储结构与用途（Set / List / String / Hash），看到 key 就知道是什么类型。
3. 可变部分（令牌 / 昵称 / 摘要）用 : 分隔，如 chat:token:{uuid} / chat:limit:{昵称}:{md5前16}。
4. 构造函数集中在此模块，避免散落 f-string 拼接出错。

key 完整清单（与 docs/architecture.md 一致）：

| key                          | 类型   | 用途              | 过期策略       | 能否重建             |
|------------------------------|--------|-------------------|----------------|----------------------|
| chat:names                   | Set    | 昵称占用集合      | 不过期         | ✅ accounts 表全量   |
| chat:token:{token}           | String | 会话令牌          | TTL 1800s (30m)| ❌ 需重新登录         |
| chat:hotmsg                  | List   | 热消息窗口        | LTRIM 控长 200 | ✅ messages 最近 200 |
| chat:pending                 | List   | 归档待写队列      | 归档后弹出     | ✅ 与 hotmsg 同源     |
| chat:archiving               | List   | 归档备份队列      | 归档确认后移除 | ✅ 与 hotmsg 同源     |
| chat:online                  | Set    | 在线集合          | 定时清理       | ❌ 属易失状态         |
| chat:active                  | Hash   | 昵称→最近活跃秒   | 定时清理       | ❌ 属易失状态         |
| chat:limit:{n}:{d}           | String | 刷屏限制标记      | TTL 120s       | ❌ 自然过期           |
"""

KEY_PREFIX = "chat:"

# ======================================================================
# 静态 key（无需拼接）
# ======================================================================

# 昵称占用集合（Set）：SADD 单命令完成"判断+写入"，F1 并发安全的核心
# Redis flush 后可从 MySQL accounts 表全量重建（见 src/rebuild.py）
NAMES_SET = "chat:names"

# 热消息窗口（List）：LPUSH 队首插入 + LTRIM 0 199 控长 200 条
# F3 首屏最近 20 条、F7 容量控制都靠这个；Redis flush 后从 messages 最近 200 条重建
HOT_LIST = "chat:hotmsg"

# 归档双队列（List）：可靠队列模式保证消息不丢
# pending  —RPOPLPUSH→ archiving —成功后 LREM→（消息落 MySQL）
# 如果崩溃在中间步，archiving 里残留的消息下次启动 recover_processing() 补写
# 重建时故意不清空，避免丢正在归档的消息
PENDING_LIST = "chat:pending"
ARCHIVING_LIST = "chat:archiving"

# 在线集合（Set）+ 活跃时间映射（Hash）
# Set：SADD/SREM/SMEMBERS 操作 O(1)，F5 在线列表全靠它
# Hash：HSET nickname timestamp，判断超时是否需要踢出
# 这两个是易失状态，Redis flush 后无法从 MySQL 重建（用户需重新登录）
ONLINE_SET = "chat:online"
ACTIVE_HASH = "chat:active"


# ======================================================================
# 动态 key（需要拼接可变部分）
# ======================================================================

def token_key(token: str) -> str:
    """会话令牌 key。

    存储命令：SET ... EX 1800 NX
    TTL 30 分钟，每次 validate 会滑动续期。
    Redis flush 后无法重建——令牌是会话级临时凭据，丢了就需要重新登录。

    格式：chat:token:7f3c9a1b2d4e... （32 位十六进制 uuid4）
    """
    return f"chat:token:{token}"


def limit_key(nickname: str, content_digest: str) -> str:
    """刷屏限制标记 key。

    存储命令：SET ... NX EX 120
    NX 保证"存在即拒绝"，EX 120 秒后自动过期，下次可发相同内容。
    构造：昵称 + 内容 MD5 前 16 位，碰撞概率极低，key 长度可控。

    格式：chat:limit:张三:a1b2c3d4e5f67890
    """
    return f"chat:limit:{nickname}:{content_digest}"
