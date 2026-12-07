"""Redis 重建脚本（N4 可恢复性）：Redis 被清空后，从 MySQL 重建可重建数据。

重建范围（与 docs/architecture.md 的登记一致）：
    - chat:names   昵称占用集合   ← 账号表全量
    - chat:hotmsg  热消息窗口     ← 消息表最近 200 条
不重建（易失状态，丢弃即消失）：token / online / active / limit。
归档队列 chat:pending / chat:archiving 不清空，避免丢消息。

执行：python -m src.rebuild
"""

import json

from src.config import config
from src.db import redis_pool
from src.services import keys, persistent


def rebuild(verbose: bool = True) -> dict:
    r = redis_pool.get_redis()

    # 1. 清空可重建的 key
    r.delete(keys.NAMES_SET, keys.HOT_LIST)

    # 2. 昵称占用集合 ← 账号表全量
    nicknames = persistent.all_nicknames()
    if nicknames:
        r.sadd(keys.NAMES_SET, *nicknames)

    # 3. 热消息窗口 ← 消息表最近 200 条（旧→新依次 LPUSH，最新的落在队首）
    messages = persistent.latest_messages(config.HOT_BACKFILL_SIZE)
    if messages:
        pipe = r.pipeline(transaction=False)
        for msg in messages:
            pipe.lpush(keys.HOT_LIST, json.dumps(msg, ensure_ascii=False))
        pipe.execute()

    # 4. 对账：与 MySQL 比对，输出差异
    expect_names = persistent.count_accounts()
    expect_msgs = persistent.count_messages()
    actual_names = r.scard(keys.NAMES_SET)
    actual_msgs = r.llen(keys.HOT_LIST)

    db_names = set(persistent.all_nicknames())
    redis_names = set(r.smembers(keys.NAMES_SET))
    name_diff = db_names.symmetric_difference(redis_names)

    db_keys = {m["key"] for m in messages}
    redis_msgs = [json.loads(x) for x in r.lrange(keys.HOT_LIST, 0, -1)]
    redis_keys = {m["key"] for m in redis_msgs}
    msg_diff = db_keys.symmetric_difference(redis_keys)

    report = {
        "nicknames": {"mysql": expect_names, "redis": actual_names, "diff": len(name_diff)},
        "hot_messages": {
            "mysql_recent": len(messages),
            "mysql_total": expect_msgs,
            "redis": actual_msgs,
            "diff": len(msg_diff),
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
