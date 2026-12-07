"""归档机制（Write-Behind）：把 Redis 中新增消息批量、幂等地写入 MySQL。

队列设计（可靠队列模式，归档不修改热窗口内容）：
    chat:pending   --RPOPLPUSH-->  chat:archiving  --成功后 LREM 移除
    - 进程在"写入 MySQL 成功"与"LREM 确认"之间崩溃：消息仍留在
      chat:archiving，下次启动时 recover_processing() 会先补写再清空。
    - INSERT IGNORE + msg_key 唯一索引保证重复归档必被丢弃（幂等）。
"""

import json
import time

from src.config import config
from src.db import mysql_pool, redis_pool
from src.services import keys, persistent


def recover_processing(r, max_items: int = 500) -> int:
    """启动恢复：上次中断留在 chat:archiving 的消息补写 MySQL 后清出队列。"""
    recovered = 0
    while recovered < max_items:
        items = r.lrange(keys.ARCHIVING_LIST, 0, -1)
        if not items:
            break
        for payload in items:
            persistent.archive_message(payload)
            r.lrem(keys.ARCHIVING_LIST, 1, payload)
            recovered += 1
    return recovered


def archive_batch(r, max_items: int = 100) -> int:
    """归档一批：RPOPLPUSH 取出 → INSERT IGNORE → LREM 确认。

    返回本轮归档条数；队列为空返回 0。
    """
    count = 0
    while count < max_items:
        payload = r.rpoplpush(keys.PENDING_LIST, keys.ARCHIVING_LIST)
        if payload is None:
            break
        persistent.archive_message(payload)
        r.lrem(keys.ARCHIVING_LIST, 1, payload)
        count += 1
    return count


def run_worker(poll_interval: float | None = None) -> None:
    """归档 worker 主循环（可独立进程运行：python -m src.archiver_worker）。"""
    interval = poll_interval or config.ARCHIVE_INTERVAL
    r = redis_pool.get_redis()
    print("[archiver] 归档 worker 已启动，轮询间隔 %.1fs" % interval)
    # 先恢复上次中断的残留
    recovered = recover_processing(r)
    if recovered:
        print(f"[archiver] 恢复上次中断的残留消息 {recovered} 条")
    while True:
        try:
            n = archive_batch(r)
            if n:
                print(f"[archiver] 本轮归档 {n} 条")
            time.sleep(interval if n == 0 else 0.05)
        except KeyboardInterrupt:
            print("[archiver] 收到退出信号，结束")
            break
        except Exception as exc:  # MySQL 不可用等：消息留在 archiving，稍后重试
            print(f"[archiver] 归档异常（稍后自动重试）: {exc}")
            time.sleep(2.0)


if __name__ == "__main__":
    run_worker()
