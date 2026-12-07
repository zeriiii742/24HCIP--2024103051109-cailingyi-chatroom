"""持久服务层：账号落库、消息归档写库、登录审计、历史分页查询。

职责边界（架构硬性约束 A1）：
- 只操作 MySQL（冷区），不参与毫秒级限流判定，不做实时状态。
"""

import json
from datetime import datetime

import pymysql

from src.db.mysql_pool import get_conn

PAGE_SIZE = 20


# ------------------------------------------------------------------
# 账号
# ------------------------------------------------------------------
def upsert_account(nickname: str) -> bool:
    """账号落库：不存在则插入，存在则更新最近登录时间。

    唯一性的最终裁决由 uk_nickname 唯一约束承担。
    返回 True 表示账号可用（新建或已存在且在用）。
    """
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            affected = cur.execute(
                "INSERT INTO accounts (nickname) VALUES (%s) "
                "ON DUPLICATE KEY UPDATE last_login_at = CURRENT_TIMESTAMP, status = 1",
                (nickname,),
            )
        conn.commit()
        return affected >= 0
    finally:
        conn.close()


def account_exists(nickname: str) -> bool:
    """查询账号是否已在 MySQL 存在（重建昵称集合时使用）。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM accounts WHERE nickname = %s", (nickname,))
            return cur.fetchone() is not None
    finally:
        conn.close()


def count_accounts() -> int:
    """账号总数（对账用）。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM accounts")
            return cur.fetchone()[0]
    finally:
        conn.close()


def all_nicknames() -> list[str]:
    """重建昵称占用集合时使用：从账号表全量读取。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT nickname FROM accounts")
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


# ------------------------------------------------------------------
# 登录审计
# ------------------------------------------------------------------
def record_audit(nickname: str, action: str, source_ip: str) -> None:
    """写登录/登出审计日志。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO audit_logs (nickname, action, source_ip) VALUES (%s, %s, %s)",
                (nickname, action, source_ip),
            )
        conn.commit()
    finally:
        conn.close()


# ------------------------------------------------------------------
# 消息归档（幂等）：msg_key 唯一索引，重复归档被丢弃
# ------------------------------------------------------------------
def archive_message(payload_json: str) -> str:
    """把一条 Redis 消息写入消息表。

    返回 'inserted'（新落库）或 'duplicate'（幂等键已存在，丢弃）。
    """
    msg = json.loads(payload_json)
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            affected = cur.execute(
                "INSERT IGNORE INTO messages (msg_key, nickname, content, sent_at) "
                "VALUES (%s, %s, %s, FROM_UNIXTIME(%s / 1000))",
                (msg["key"], msg["nick"], msg["content"], msg["ts"]),
            )
        conn.commit()
        return "inserted" if affected == 1 else "duplicate"
    finally:
        conn.close()


def count_messages() -> int:
    """消息表总条数（对账用）。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM messages")
            return cur.fetchone()[0]
    finally:
        conn.close()


def latest_messages(limit: int = 200) -> list[dict]:
    """取最近 limit 条消息（旧→新），用于缓存回填与 Redis 重建。"""
    conn = get_conn()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                "SELECT msg_key, nickname, content, "
                "ROUND(UNIX_TIMESTAMP(sent_at) * 1000) AS ts "
                "FROM messages ORDER BY id DESC LIMIT %s",
                (limit,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    rows.reverse()
    return [
        {"key": r["msg_key"], "nick": r["nickname"], "content": r["content"], "ts": int(r["ts"])}
        for r in rows
    ]


# ------------------------------------------------------------------
# 历史分页（F6）：主键游标分页，走主键索引，数据不重不漏
# ------------------------------------------------------------------
def fetch_history_page(before_id: int | None, page_size: int = PAGE_SIZE) -> dict:
    """按主键游标向前翻页。

    before_id 为空表示第一页（最新 20 条）；否则取 id < before_id 的前 page_size 条。
    多取 1 条判断 has_more，避免额外 COUNT。
    """
    conn = get_conn()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            if before_id is None:
                sql = ("SELECT id, nickname, content, "
                       "ROUND(UNIX_TIMESTAMP(sent_at) * 1000) AS ts "
                       "FROM messages ORDER BY id DESC LIMIT %s")
                args = (page_size + 1,)
            else:
                sql = ("SELECT id, nickname, content, "
                       "ROUND(UNIX_TIMESTAMP(sent_at) * 1000) AS ts "
                       "FROM messages WHERE id < %s ORDER BY id DESC LIMIT %s")
                args = (before_id, page_size + 1)
            cur.execute(sql, args)
            rows = cur.fetchall()
    finally:
        conn.close()

    has_more = len(rows) > page_size
    rows = rows[:page_size]
    return {
        "messages": [
            {"id": r["id"], "nick": r["nickname"], "content": r["content"], "ts": int(r["ts"])}
            for r in rows
        ],
        "has_more": has_more,
        "oldest_id": rows[-1]["id"] if rows else None,
    }
