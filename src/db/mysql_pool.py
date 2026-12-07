"""MySQL 连接池（持久服务层专用）。

架构约束 A1：
- 视图层（src/app.py）与实时服务层（src/services/realtime.py）不得直接 import 此模块。
- 所有 MySQL 读写必须经由 src/services/persistent.py 的函数发起，
  避免在路由里散落 SQL 导致职责边界模糊。

连接池说明：
- 使用 DBUtils.PooledDB + PyMySQL 组合
- 懒加载：首次 get_pool() 时才初始化，进程生命周期内单例
- autocommit=True：每条 SQL 自动提交，配合 INSERT IGNORE 天然幂等
- 用完必须 conn.close() 归还连接，否则池会耗尽
"""

import pymysql
from dbutils.pooled_db import PooledDB

from src.config import config

# 进程级连接池单例，None 表示尚未初始化
_pool: PooledDB | None = None


def get_pool() -> PooledDB:
    """懒加载并返回进程级 MySQL 连接池。

    配置说明：
    - maxconnections=16：Flask threaded=True 时最多 16 并发，够用且不浪费
    - mincached=2：空闲时保持 2 条，避免首次请求建连延迟
    - blocking=True：池耗尽时等待而非报错（业务低峰不会触发，高峰兜底）
    - autocommit=True：归档 INSERT IGNORE 不手动 commit 也能落库
    """
    global _pool
    if _pool is None:
        _pool = PooledDB(
            creator=pymysql,
            maxconnections=16,
            mincached=2,
            blocking=True,
            host=config.MYSQL_HOST,
            port=config.MYSQL_PORT,
            user=config.MYSQL_USER,
            password=config.MYSQL_PASSWORD,
            database=config.MYSQL_DB,
            charset="utf8mb4",       # 支持 emoji 和全量中文
            autocommit=True,         # 单条 SQL 自动提交，无需手动 commit/rollback
        )
    return _pool


def get_conn() -> pymysql.connections.Connection:
    """从连接池取一条可用连接。

    Returns:
        PyMySQL Connection 对象（autocommit 模式）

    调用规范：
        必须用 try/finally 包起来，finally 里 conn.close() 归还池。
        示例见 src/services/persistent.py 里每个函数的写法。
    """
    return get_pool().connection()


def mysql_alive() -> bool:
    """MySQL 健康探测。

    Returns:
        True = MySQL 可达；False = MySQL 不可用（此时 Flask 走降级分支）

    降级场景（登录、发消息等操作）：
    - MySQL 不可用时登录仍放行，实时聊天照常，历史分页返回 503
    - 归档 worker 捕获异常后 sleep 2s 重试，消息留在 chat:archiving 队列不丢
    """
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")   # 最轻量的心跳 SQL，走协议层不触数据
        conn.close()
        return True
    except Exception:
        return False
