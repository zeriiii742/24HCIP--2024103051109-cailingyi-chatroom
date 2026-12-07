"""持久服务层——MySQL 冷区的全部读写操作。

架构硬性约束 A1（对应 docs/architecture.md）：
1. 只操作 MySQL（权威持久层），不参与毫秒级限流判定，不做实时状态。
2. 实时状态（在线、令牌、热窗口）一律在 realtime.py / Redis 热区处理。
3. 连接从 src.db.mysql_pool.get_conn() 取，用完必须 close() 归还池。
4. INSERT IGNORE + 唯一索引 保证每条写操作天然幂等（归档重试不重复）。

本模块覆盖的验收项：
- F1 账号落库（昵称唯一性最终裁决）
- F6 历史分页查询（主键游标分页，走主键索引不重不漏）
- N3 落地时延（Write-Behind 异步归档）
- N4 可恢复性（重建脚本从 MySQL 回源 Redis）

数据库表结构（详见 sql/init.sql）：
    accounts    账号表（uk_nickname 唯一约束）
    messages    消息表（uk_msg_key 幂等键唯一约束 + idx_sent_at / idx_nick_id 索引）
    audit_logs  登录审计表
"""

import json
from datetime import datetime

import pymysql

from src.db.mysql_pool import get_conn

# F6 每页 20 条（与验收项一致）
PAGE_SIZE = 20


# ======================================================================
# 账号相关 —— 唯一性的最终裁决
# ----------------------------------------------------------------------
# Redis SADD 是"第一关"（快速拒绝重复登录），但它不是最终裁决——
# 理论上 Redis flush 后 SADD 结果丢失，此时 MySQL 的 uk_nickname
# 唯一约束才是兜底的最终防线。这是 Cache-Aside 架构"缓存可丢，数据库不能丢"的体现。
# ======================================================================

def upsert_account(nickname: str) -> bool:
    """账号落库：不存在则 INSERT，存在则 UPDATE 最近登录时间。

    Args:
        nickname: 已通过 Redis SADD 占位成功的昵称

    Returns:
        True = 账号可用（新建或已存在且在用）

    SQL 说明：
        INSERT ... ON DUPLICATE KEY UPDATE
        uk_nickname 冲突时不报错，转而更新 last_login_at 和 status。
        这样用户重复登录（比如 Cookie 还在但 Redis 清了）不会报错。

    为什么不报错？
        Redis SADD 已占过位，MySQL 再报重复说明 Redis 和 MySQL 不一致（比如 Redis flush 后重建），
        此时 ON DUPLICATE KEY 兜底让账号"恢复在线"，用户无感。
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
        return affected >= 0    # ON DUPLICATE KEY 时 affected=2，但 >=0 都算成功
    finally:
        conn.close()


def account_exists(nickname: str) -> bool:
    """查询账号是否已在 MySQL 存在（重建昵称集合时使用）。

    执行路径：SELECT 1 FROM accounts WHERE nickname = ? → 走 uk_nickname 唯一索引，O(1)。
    """
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM accounts WHERE nickname = %s", (nickname,))
            return cur.fetchone() is not None
    finally:
        conn.close()


def count_accounts() -> int:
    """账号总数（rebuild.py 对账用）。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM accounts")
            return cur.fetchone()[0]
    finally:
        conn.close()


def all_nicknames() -> list[str]:
    """重建昵称占用集合时使用：从账号表全量读取所有昵称。

    rebuild.py 先删 chat:names，再 SADD 全量昵称回 Redis，
    实现"Redis flush 后从 MySQL 恢复"（N4 可恢复性）。
    """
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT nickname FROM accounts")
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


# ======================================================================
# 登录审计
# ----------------------------------------------------------------------
# 记录每次 login / logout，留痕可追溯。
# 写库失败不影响主流程（登录/登出照常）——审计是旁路功能。
# ======================================================================

def record_audit(nickname: str, action: str, source_ip: str) -> None:
    """写登录/登出审计日志。

    Args:
        nickname: 操作者昵称
        action: "login" 或 "logout"
        source_ip: request.remote_addr（可能为空，视图层已兜底为 "-"）

    索引：idx_nick_time(nickname, created_at) 支持"按昵称查最近登录"的审计场景。
    """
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


# ======================================================================
# 消息归档 —— 幂等落库（Write-Behind 的持久化端）
# ----------------------------------------------------------------------
# 写入者：src/services/archiver.py 的 archive_batch() 后台 worker
# 幂等保证：msg_key CHAR(32) 有唯一索引 + INSERT IGNORE
#   - 同一消息归档两次 → 第二次被 IGNORE，affected=0，返回 "duplicate"
#   - 归档 worker 异常重启后 recover_processing() 补写 → 不产生重复数据
# ======================================================================

def archive_message(payload_json: str) -> str:
    """把一条 Redis 消息 JSON 写入 messages 表。

    Args:
        payload_json: Redis 里存的 JSON 字符串（见 realtime.push_hot_message）

    Returns:
        "inserted" = 新落库成功（affected=1）
        "duplicate" = 幂等键已存在，被 IGNORE 丢弃（affected=0）

    时间转换：
        Redis 存毫秒时间戳，MySQL 存 DATETIME(3)。
        FROM_UNIXTIME(ts/1000) 做除法转秒再转 datetime，精度保留到毫秒。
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
    """消息表总条数（rebuild.py 对账用）。"""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM messages")
            return cur.fetchone()[0]
    finally:
        conn.close()


def latest_messages(limit: int = 200) -> list[dict]:
    """取最近 limit 条消息（旧→新顺序），用于：
    1. Cache-Aside 缓存回填：/api/state 发现 Redis 热窗口为空 → 从 MySQL 取最近 200 条灌回去
    2. rebuild.py 重建：Redis flush 后从 MySQL 回源热窗口

    Args:
        limit: 取多少条，默认 200（与 HOT_BACKFILL_SIZE 对齐）

    Returns:
        list[dict]，每条包含 key/nick/content/ts(毫秒时间戳)，顺序 旧→新

    为什么先 ORDER BY id DESC 再 reverse()？
        MySQL 用 DESC LIMIT 走主键索引很快；取出来是新→旧，
        Python 里 reverse() 一下变成旧→新，灌回 Redis LPUSH 后队首 = 最新。
    """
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
    # MySQL DESC 拿出来是新→旧，reverse 变旧→新
    rows.reverse()
    return [
        {"key": r["msg_key"], "nick": r["nickname"], "content": r["content"], "ts": int(r["ts"])}
        for r in rows
    ]


# ======================================================================
# F6 历史分页 —— 主键游标分页
# ----------------------------------------------------------------------
# 为什么不用 OFFSET/LIMIT？
#   OFFSET 50000 LIMIT 20 → MySQL 要先扫过前 50020 行再丢掉前 50000，O(N)。
#   游标分页：WHERE id < last_id ORDER BY id DESC LIMIT 20 → 直接走主键索引，O(log N)。
#   数据不重不漏：主键递增天然有序，WHERE id < last_id 严格向前翻页。
# ======================================================================

def fetch_history_page(before_id: int | None, page_size: int = PAGE_SIZE) -> dict:
    """F6 历史分页：按主键游标向前翻页（只走 MySQL，不查 Redis）。

    Args:
        before_id: None = 第一页（取最新 20 条）
                   int = 继续往前翻，取 id < before_id 的前 page_size 条
        page_size: 每页条数，默认 20

    Returns:
        dict 格式：
        {
            "messages": [ {id, nick, content, ts}, ... ],  ← 新→旧
            "has_more": True/False,                        ← 是否还有更早的
            "oldest_id": 最小 id（供下一次翻页用）或 None
        }

    为什么 page_size+1？
        多取 1 条判断 has_more，省一次额外 SELECT COUNT(*)。
        如果取到 page_size+1 条 → 后面还有；≤ page_size 条 → 到顶了。
    """
    conn = get_conn()
    try:
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            if before_id is None:
                # 第一页：取最新 page_size+1 条
                sql = ("SELECT id, nickname, content, "
                       "ROUND(UNIX_TIMESTAMP(sent_at) * 1000) AS ts "
                       "FROM messages ORDER BY id DESC LIMIT %s")
                args = (page_size + 1,)
            else:
                # 后续页：取 id < before_id 的最新 page_size+1 条
                sql = ("SELECT id, nickname, content, "
                       "ROUND(UNIX_TIMESTAMP(sent_at) * 1000) AS ts "
                       "FROM messages WHERE id < %s ORDER BY id DESC LIMIT %s")
                args = (before_id, page_size + 1)
            cur.execute(sql, args)
            rows = cur.fetchall()
    finally:
        conn.close()

    has_more = len(rows) > page_size     # 多取到了 → 说明还有更早的
    rows = rows[:page_size]              # 砍掉多取的那条
    return {
        "messages": [
            {"id": r["id"], "nick": r["nickname"], "content": r["content"], "ts": int(r["ts"])}
            for r in rows
        ],
        "has_more": has_more,
        "oldest_id": rows[-1]["id"] if rows else None,   # 供下一次 before_id 参数用
    }
