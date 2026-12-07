"""MySQL 连接池：持久服务层专用（视图层与实时服务层不得直接使用）。"""

import pymysql
from dbutils.pooled_db import PooledDB

from src.config import config

_pool: PooledDB | None = None


def get_pool() -> PooledDB:
    """懒加载进程级连接池。"""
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
            charset="utf8mb4",
            autocommit=True,
        )
    return _pool


def get_conn() -> pymysql.connections.Connection:
    """从连接池取一条连接（autocommit，用完归还即可）。"""
    return get_pool().connection()


def mysql_alive() -> bool:
    """健康探测：MySQL 不可用时走降级分支。"""
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        conn.close()
        return True
    except Exception:
        return False
