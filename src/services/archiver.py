"""Write-Behind 归档 Worker——把 Redis 中新增消息批量、幂等地写入 MySQL。

架构位置：
    请求 → Flask 路由 → realtime.push_hot_message() 写 Redis + chat:pending → 立即返回
                                                                    ↓
                                              archiver.run_worker() 后台线程（本模块）
                                                                    ↓
                                                           archive_message() INSERT IGNORE MySQL

可靠队列模式（为什么需要双队列？）：
    chat:pending  --RPOPLPUSH-->  chat:archiving  --成功后 LREM--> （消息落 MySQL）

    单一 RPOP 不可靠：弹出后进程崩溃 → 消息丢失。
    双队列 RPOPLPUSH 可靠：
      1. RPOPLPUSH 把消息从 pending 移到 archiving（原子操作，相当于"正在处理"标记）
      2. 写 MySQL（INSERT IGNORE 保证幂等）
      3. LREM archiving 移除（确认处理完成）
      - 如果第 2 步进程崩溃 → 消息留在 archiving，下次启动 recover_processing() 补写
      - 如果第 3 步进程崩溃 → 消息也留在 archiving，下次补写时 INSERT IGNORE 丢弃重复

幂等保证：
    INSERT IGNORE + msg_key 唯一索引 = 同一条消息归档 N 次也只有 1 条入库。
    这是 Write-Behind 模式"最终一致"的基础。

运行方式：
    - 内置在 Flask 进程里：app.py 的 start_background_workers() 会拉起
    - 也可独立进程：python -m src.archiver （方便调试时单独观察日志）
"""

import json
import time

from src.config import config
from src.db import mysql_pool, redis_pool
from src.services import keys, persistent


def recover_processing(r, max_items: int = 500) -> int:
    """启动恢复：把上次中断留在 chat:archiving 的残留消息补写 MySQL。

    Args:
        r: Redis 客户端（由 run_worker 传入，避免重复建连接）
        max_items: 最多恢复多少条（防止 archiving 堆积时启动卡太久）

    Returns:
        实际恢复的消息条数

    为什么先恢复再跑主循环？
        如果上次崩溃时 archiving 里还有没写完的消息，直接开始新归档会让这些消息越堆越多。
        先清干净再进主循环，保证 pending → archiving → MySQL 队列始终是线性推进的。
    """
    recovered = 0
    while recovered < max_items:
        items = r.lrange(keys.ARCHIVING_LIST, 0, -1)
        if not items:
            break
        for payload in items:
            persistent.archive_message(payload)     # INSERT IGNORE 幂等，写过的自动跳过
            r.lrem(keys.ARCHIVING_LIST, 1, payload)  # 确认完成，从备份队列移除
            recovered += 1
    return recovered


def archive_batch(r, max_items: int = 100) -> int:
    """归档一批：RPOPLPUSH 取出 → INSERT IGNORE → LREM 确认。

    Args:
        r: Redis 客户端
        max_items: 本轮最多归档多少条（防止 MySQL 慢时单次卡太久）

    Returns:
        本轮成功归档的条数（0 表示队列为空，worker 应该 sleep 等待）

    为什么 100 条一批？
        太多 → MySQL 写入时间拉长，Redis pending 堆积；
        太少 → 轮询开销大，一次网络往返只写一条不划算；
        100 是经验值，pending 满时 0.5s 就能清空，快得足够让用户无感。

    RPOPLPUSH 原子性：
        Redis 单命令，不可能"弹出了但没移到 archiving"——
        这是可靠队列的基石，绝不能拆成 RPOP + LPUSH 两条。
    """
    count = 0
    while count < max_items:
        # RPOPLPUSH：从 pending 队尾弹出 → 推入 archiving 队尾（原子）
        payload = r.rpoplpush(keys.PENDING_LIST, keys.ARCHIVING_LIST)
        if payload is None:
            break   # pending 空了，本轮结束
        # 写 MySQL（INSERT IGNORE 幂等）
        persistent.archive_message(payload)
        # 写成功 → 从 archiving 确认移除
        r.lrem(keys.ARCHIVING_LIST, 1, payload)
        count += 1
    return count


def run_worker(poll_interval: float | None = None) -> None:
    """归档 worker 主循环。

    Args:
        poll_interval: 轮询间隔（秒），默认 config.ARCHIVE_INTERVAL = 0.5s

    节奏：
        pending 非空 → 连续归档，sleep 0.05s（快速清空积压）
        pending 为空 → sleep poll_interval（省 CPU）
        MySQL 异常 → sleep 2s 重试（消息留在 archiving 不丢）
        KeyboardInterrupt → 正常退出（Ctrl+C 或 Flask 进程结束）
    """
    interval = poll_interval or config.ARCHIVE_INTERVAL
    r = redis_pool.get_redis()
    print("[archiver] 归档 worker 已启动，轮询间隔 %.1fs" % interval)

    # 先恢复上次中断的残留（archiving 里还有消息就先补写清干净）
    recovered = recover_processing(r)
    if recovered:
        print(f"[archiver] 恢复上次中断的残留消息 {recovered} 条")

    # 主循环
    while True:
        try:
            n = archive_batch(r)
            if n:
                print(f"[archiver] 本轮归档 {n} 条")
                # 有积压 → 快速再扫一轮（0.05s 后再来）
                time.sleep(0.05)
            else:
                # 队列为空 → 正常轮询间隔
                time.sleep(interval)
        except KeyboardInterrupt:
            print("[archiver] 收到退出信号，结束")
            break
        except Exception as exc:
            # MySQL 不可用 / Redis 抖动等：消息留在 archiving，稍后重试
            print(f"[archiver] 归档异常（稍后自动重试）: {exc}")
            time.sleep(2.0)   # 比正常轮询多 sleep 1.5s，避免打挂 MySQL


if __name__ == "__main__":
    # 支持独立进程运行：python -m src.archiver
    run_worker()
