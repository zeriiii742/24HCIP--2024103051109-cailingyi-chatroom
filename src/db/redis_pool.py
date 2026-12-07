"""Redis 连接池（实时服务层专用）。

架构约束 A1：
- 持久服务层（src/services/persistent.py）不得 import 此模块。
- 所有 Redis 命令必须经由 src/services/realtime.py 的函数发起，
  避免在路由或持久层里散落 Redis 客户端调用，保持热/冷区边界清晰。

连接池说明：
- 使用 redis-py 的 ConnectionPool + Redis 组合
- 懒加载：首次 get_pool() 时才初始化，进程生命周期内单例
- decode_responses=True：所有返回值自动 str 解码，省去 .decode()
- protocol=2：RESP2 协议，兼容性最好
"""

import redis

from src.config import config

# 进程级连接池单例，None 表示尚未初始化
_pool: redis.ConnectionPool | None = None


def get_pool() -> redis.ConnectionPool:
    """懒加载并返回进程级 Redis 连接池。

    配置说明：
    - max_connections=64：比 MySQL 连接池大，因为 Redis 是热区高频读写
    - decode_responses=True：SET/GET 返回 str 而非 bytes，业务层直接用
    - protocol=2：RESP2 协议，兼容 Redis 5.0+ 任意版本
    """
    global _pool
    if _pool is None:
        _pool = redis.ConnectionPool(
            host=config.REDIS_HOST,
            port=config.REDIS_PORT,
            db=config.REDIS_DB,
            decode_responses=True,
            max_connections=64,
            protocol=2,
        )
    return _pool


def get_redis() -> redis.Redis:
    """获取 Redis 客户端实例（共享同一连接池）。

    Returns:
        redis.Redis 实例，所有命令通过它发起

    调用方式：
        from src.db.redis_pool import get_redis
        r = get_redis()
        r.set("key", "value", ex=30)
    """
    return redis.Redis(connection_pool=get_pool())
