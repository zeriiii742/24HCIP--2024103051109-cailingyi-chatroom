"""全局配置模块：从项目根目录的 .env 文件读取配置。

设计原则：
1. 敏感信息（数据库密码等）存 .env，.env 已加入 .gitignore，永不入库。
2. 业务参数集中在此处定义，避免散落硬编码，方便答辩时逐项说明。
3. 所有配置项均有合理默认值，本地开箱即用。

架构分层约束的来源（对应 docs/architecture.md）：
- SESSION_TTL / DUP_CONTENT_TTL → Redis 热区 TTL 策略
- HOT_WINDOW_SIZE / HOT_BACKFILL_SIZE → Cache-Aside 与 Write-Behind 的窗口容量
- ONLINE_TIMEOUT → F5 在线清理兜底机制的判定阈值
- ARCHIVE_INTERVAL → Write-Behind 归档 worker 的轮询节奏
"""

import os
from pathlib import Path

from dotenv import load_dotenv

# 项目根目录 = src 的上一级（config.py 在 src/ 下）
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# 加载 .env（文件不存在也不报错，此时所有配置走默认值）
load_dotenv(PROJECT_ROOT / ".env")


def _int(key: str, default: int) -> int:
    """安全读取整数环境变量。

    Args:
        key: 环境变量名
        default: 读取失败或值非法时返回的默认值

    Returns:
        解析后的整数
    """
    try:
        return int(os.getenv(key, default))
    except (TypeError, ValueError):
        return default


class Config:
    """集中式配置类——所有常量以类属性形式定义，config 作为单例导出。"""

    # ================================================================
    # Flask 视图层相关
    # ================================================================
    FLASK_HOST = os.getenv("FLASK_HOST", "127.0.0.1")   # 监听地址
    FLASK_PORT = _int("FLASK_PORT", 5000)               # 监听端口
    SECRET_KEY = os.getenv("SECRET_KEY", "chatroom-dev-secret")  # Flask session 签名密钥

    # ================================================================
    # MySQL（权威持久层 / 冷区）
    # 职责：账号表、消息表、审计表的 CRUD；只做历史事实存储
    # ================================================================
    MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = _int("MYSQL_PORT", 3306)
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
    MYSQL_DB = os.getenv("MYSQL_DB", "chatroom")

    # ================================================================
    # Redis（实时缓存与状态层 / 热区）
    # 职责：毫秒级在线状态、令牌、热消息窗口、刷屏限流
    # ================================================================
    REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
    REDIS_PORT = _int("REDIS_PORT", 6379)
    REDIS_DB = _int("REDIS_DB", 0)

    # ================================================================
    # 业务参数（架构硬性约束 A1-A4 的量化落地）
    # ================================================================
    SESSION_TTL = _int("SESSION_TTL", 1800)         # F2：会话令牌 30 分钟过期（SET ... EX 1800）
    HOT_WINDOW_SIZE = _int("HOT_WINDOW_SIZE", 200)  # F3/F7：热窗口 ≤ 200 条（LPUSH+LTRIM 控长）
    HOT_BACKFILL_SIZE = _int("HOT_BACKFILL_SIZE", 200)  # 缓存回填时从 MySQL 取最近 200 条
    ONLINE_TIMEOUT = _int("ONLINE_TIMEOUT", 600)     # F5：10 分钟无活动视为离线（心跳兜底）
    DUP_CONTENT_TTL = _int("DUP_CONTENT_TTL", 120)  # F4：刷屏限制标记 120 秒（SET NX EX）
    ARCHIVE_INTERVAL = 0.5                          # Write-Behind：归档 worker 每 0.5s 轮询一次


# 全局单例，所有模块通过 from src.config import config 使用
config = Config()
