"""Redis 重建脚本（N4 可恢复性验收项）。

场景：
    运维操作（redis-cli FLUSHDB） / Redis 异常重启后数据丢失 →
    运行本脚本，从 MySQL 把"可重建"的 Redis 数据重新灌回去。

重建范围（与 docs/architecture.md 的登记一致）：
    chat:names   Set  昵称占用集合    ← accounts 表全量（可重建）
    chat:hotmsg  List 热消息窗口      ← messages 表最近 200 条（可重建）

不重建的 key（易失状态，丢失即丢失，合理）：
    chat:token:{*}  会话令牌       → 用户需重新登录
    chat:online     在线集合       → 用户重新登录后自动重建
    chat:active     活跃时间戳     → 心跳机制重建
    chat:limit:{*}  刷屏限制标记   → 自然过期，不必恢复
    chat:pending / chat:archiving  归档队列 → 不清空避免丢消息

对账：
    重建完成后自动对比 MySQL 与 Redis 的差异，输出对账报告。
    差异=0 表示重建完整一致；差异≠0 表示 MySQL 有数据但 Redis 没重建回来（不应出现）。

运行：
    python -m src.rebuild
"""

import json

from src.config import config
from src.db import redis_pool
from src.services import keys, persistent


def rebuild(verbose: bool = True) -> dict:
    """执行完整的 Redis 重建流程 + 对账。

    Args:
        verbose: True = 打印对账报告（默认，适合手动跑）；False = 静默（适合测试）

    Returns:
        dict 格式的对账报告：
        {
            "nicknames":     {"mysql": N, "redis": N, "diff": 0},
            "hot_messages":  {"mysql_recent": N, "mysql_total": N, "redis": N, "diff": 0}
        }
    """
    r = redis_pool.get_redis()

    # ==================================================================
    # 第 1 步：清空要重建的 key
    # 只删 names 和 hotmsg，不碰 pending/archiving（避免丢归档消息）
    # ==================================================================
    r.delete(keys.NAMES_SET, keys.HOT_LIST)

    # ==================================================================
    # 第 2 步：重建昵称占用集合
    # 来源：accounts 表全量昵称（账号是永久事实，全部灌回）
    # SADD 接受可变参数，一次性全量添加，比一条条加快得多
    # ==================================================================
    nicknames = persistent.all_nicknames()
    if nicknames:
        r.sadd(keys.NAMES_SET, *nicknames)

    # ==================================================================
    # 第 3 步：重建热消息窗口
    # 来源：messages 表最近 200 条（旧→新）
    # 逐条 LPUSH → 最新的落在队首，与正常写入顺序一致
    # 用 pipeline 批量执行，减少网络往返
    # ==================================================================
    messages = persistent.latest_messages(config.HOT_BACKFILL_SIZE)
    if messages:
        pipe = r.pipeline(transaction=False)
        for msg in messages:
            pipe.lpush(keys.HOT_LIST, json.dumps(msg, ensure_ascii=False))
        pipe.execute()

    # ==================================================================
    # 第 4 步：对账 —— 验证 Redis 重建的数据与 MySQL 事实一致
    # ==================================================================

    # 4a. 昵称对账：MySQL 集合 vs Redis 集合，求对称差集
    expect_names = persistent.count_accounts()
    actual_names = r.scard(keys.NAMES_SET)
    db_names = set(persistent.all_nicknames())
    redis_names = set(r.smembers(keys.NAMES_SET))
    name_diff = db_names.symmetric_difference(redis_names)   # 两边都有但不同的元素

    # 4b. 消息对账：MySQL 最近 200 条 vs Redis 热窗口，幂等键集合对比
    expect_msgs = persistent.count_messages()
    actual_msgs = r.llen(keys.HOT_LIST)
    db_keys = {m["key"] for m in messages}                   # MySQL 最近 200 条的幂等键
    redis_msgs = [json.loads(x) for x in r.lrange(keys.HOT_LIST, 0, -1)]
    redis_keys = {m["key"] for m in redis_msgs}              # Redis 热窗口的幂等键
    msg_diff = db_keys.symmetric_difference(redis_keys)      # 键集合的对称差

    report = {
        "nicknames": {
            "mysql": expect_names,
            "redis": actual_names,
            "diff": len(name_diff),
        },
        "hot_messages": {
            "mysql_recent": len(messages),     # MySQL 最近 200 条（可能不足 200）
            "mysql_total": expect_msgs,         # MySQL 全量消息数
            "redis": actual_msgs,               # Redis 热窗口实际条数
            "diff": len(msg_diff),               # 两边键集合差异条数
        },
    }

    if verbose:
        print("=" * 50)
        print("Redis 重建完成，对账结果：")
        print(f"  昵称集合   MySQL={expect_names}  Redis={actual_names}  差异={len(name_diff)}")
        print(f"  热消息窗口 MySQL最近200条={len(messages)}  Redis={actual_msgs}  差异={len(msg_diff)}")
        if name_diff:
            print(f"  昵称差异明细: {name_diff}")
        if msg_diff:
            print(f"  消息差异明细: {msg_diff}")
        ok = report["nicknames"]["diff"] == 0 and report["hot_messages"]["diff"] == 0
        print("对账结论:", "差异为 0，重建一致 ✓" if ok else "存在差异 ✗")
        print("=" * 50)

    return report


if __name__ == "__main__":
    rebuild()
