"""全局配置：从项目根目录的 .env 读取（敏感信息不入库）。"""

import os
from pathlib import Path

from dotenv import load_dotenv

# 项目根目录 = src 的上一级
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def _int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


class Config:
    # Flask
    FLASK_HOST = os.getenv("FLASK_HOST", "127.0.0.1")
    FLASK_PORT = _int("FLASK_PORT", 5000)
    SECRET_KEY = os.getenv("SECRET_KEY", "chatroom-dev-secret")

    # MySQL（权威持久层 / 冷区）
    MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = _int("MYSQL_PORT", 3306)
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
    MYSQL_DB = os.getenv("MYSQL_DB", "chatroom")

    # Redis（实时缓存与状态层 / 热区）
    REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
    REDIS_PORT = _int("REDIS_PORT", 6379)
    REDIS_DB = _int("REDIS_DB", 0)

    # 业务参数
    SESSION_TTL = _int("SESSION_TTL", 1800)        # 会话令牌有效期 30 分钟
    HOT_WINDOW_SIZE = _int("HOT_WINDOW_SIZE", 200)  # 热消息窗口长度
    HOT_BACKFILL_SIZE = _int("HOT_BACKFILL_SIZE", 200)
    ONLINE_TIMEOUT = _int("ONLINE_TIMEOUT", 600)    # 10 分钟无活动视为离线
    DUP_CONTENT_TTL = _int("DUP_CONTENT_TTL", 120)  # 刷屏限制标记 120 秒
    ARCHIVE_INTERVAL = 0.5                          # 归档 worker 轮询间隔（秒）


config = Config()
