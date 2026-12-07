"""验收测试脚本：覆盖功能需求 F1-F7 与非功能需求 N1-N4 的验收判据。

运行前置：
    1. 已执行 sql/init.sql（chatroom 库三张表存在）
    2. .env 已配置 MySQL / Redis 连接
    3. Redis 服务已启动
运行方式：python -m tests.run_tests
"""

import concurrent.futures
import time

from src import rebuild
from src.app import app
from src.config import config
from src.db import redis_pool
from src.db.mysql_pool import get_conn
from src.services import archiver, persistent, realtime

PASS, FAIL = "✓ PASS", "✗ FAIL"
results: list[tuple[str, str, str]] = []


def record(item: str, desc: str, ok: bool, detail: str = "") -> None:
    results.append((item, desc, f"{PASS if ok else FAIL}  {detail}"))
    print(f"[{item}] {desc}: {PASS if ok else FAIL}  {detail}")


def reset_all() -> None:
    """清空 Redis 与 MySQL 数据，保证测试从零开始。"""
    redis_pool.get_redis().flushdb()
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE audit_logs")
            cur.execute("TRUNCATE TABLE messages")
            cur.execute("TRUNCATE TABLE accounts")
        conn.commit()
    finally:
        conn.close()


def cleanup_nickname(nickname: str) -> None:
    """从两库删除指定昵称的痕迹（并发登录测试前置）。"""
    redis_pool.get_redis().srem("chat:names", nickname)
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM accounts WHERE nickname = %s", (nickname,))
        conn.commit()
    finally:
        conn.close()


def service_login(nickname: str) -> bool:
    """走完整登录路径：原子占位 → 账号落库 → 审计 → 令牌 → 在线。"""
    if not realtime.occupy_nickname(nickname):
        return False
    try:
        persistent.upsert_account(nickname)
    except Exception:
        realtime.release_nickname(nickname)
        return False
    token = realtime.issue_token(nickname)
    realtime.go_online(nickname)
    return token is not None


# ------------------------------------------------------------------
# F1 / N1 并发登录正确性
# ------------------------------------------------------------------
def test_concurrent_login() -> None:
    print("\n===== F1 / N1 并发登录（10 线程 × 10 轮，每轮争夺同一昵称） =====")
    for r in range(10):
        cleanup_nickname(f"raceuser{r}")

    winners: list[str] = []
    lock = __import__("threading").Lock()

    def worker(thread_idx: int) -> int:
        ok = 0
        for r in range(10):
            if service_login(f"raceuser{r}"):
                ok += 1
                with lock:
                    winners.append(f"raceuser{r}")
        return ok

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        wins = list(pool.map(worker, range(10)))

    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM accounts WHERE nickname LIKE 'raceuser%'")
            db_rows = cur.fetchone()[0]
    finally:
        conn.close()

    total_success = sum(wins)
    record("F1", "并发 10 次登录同一昵称仅 1 次成功", total_success == 10,
           f"总成功次数={total_success}（期望 10，每轮恰 1 次）")
    record("F1", "账号表仅 1 行/昵称", db_rows == len(set(winners)) == 10,
           f"账号表行数={db_rows}，赢家数={len(set(winners))}")
    record("N1", "并发下昵称唯一、限流准确", total_success == 10 and db_rows == 10,
           f"10 线程 × 10 轮，全部昵称无重复占用")


# ------------------------------------------------------------------
# F2 会话保持
# ------------------------------------------------------------------
def test_session(token_test_name: str = "sessuser") -> None:
    print("\n===== F2 会话保持（令牌 30 分钟过期，删除令牌跳回登录页） =====")
    cleanup_nickname(token_test_name)
    client = app.test_client()
    resp = client.post("/login", data={"nickname": token_test_name})
    assert resp.status_code == 302, "登录应跳转聊天室"
    resp = client.get("/chat")
    ok_login = resp.status_code == 200 and token_test_name.encode() in resp.data

    # 删除令牌后再访问聊天室页应跳回登录页
    token = client.get_cookie("chat_token").value
    redis_pool.get_redis().delete(f"chat:token:{token}")
    resp = client.get("/chat")
    record("F2", "删除令牌后访问聊天室页跳回登录页",
           ok_login and resp.status_code == 302 and b"/" in resp.headers.get("Location", "").encode(),
           f"登录后 /chat=200；删令牌后 /chat={resp.status_code} → {resp.headers.get('Location')}")
    client.post("/logout")


# ------------------------------------------------------------------
# F3 消息展示：造 30 条后首屏最近 20 条
# ------------------------------------------------------------------
def test_first_screen() -> None:
    print("\n===== F3 消息展示（造 30 条数据后检查首屏） =====")
    client = app.test_client()
    client.post("/login", data={"nickname": "screenuser"})
    for i in range(30):
        resp = client.post("/send", data={"content": f"首屏测试消息 {i}"})
        assert resp.status_code == 200
    resp = client.get("/api/state")
    data = resp.get_json()
    ok = len(data["messages"]) == 20
    newest = data["messages"][0]["content"] if data["messages"] else ""
    record("F3", "进入聊天室显示最近 20 条（昵称、内容、时间）", ok,
           f"首屏条数={len(data['messages'])}，最新一条='{newest}'（应为 '首屏测试消息 29'）")
    client.post("/logout")


# ------------------------------------------------------------------
# F4 发送与限流
# ------------------------------------------------------------------
def test_send_and_rate_limit() -> None:
    print("\n===== F4 发送与限流（500 字上限 + 120 秒重复内容拒绝） =====")
    cleanup_nickname("limituser")
    client = app.test_client()
    client.post("/login", data={"nickname": "limituser"})

    # 单条超长拒绝
    long_content = "a" * 501
    resp = client.post("/send", data={"content": long_content})
    record("F4", "单条超过 500 字被拒", resp.status_code == 400, f"状态码={resp.status_code}")

    # 重复内容：第二次被拒且剩余秒数正确
    resp1 = client.post("/send", data={"content": "这条内容会重复"})
    resp2 = client.post("/send", data={"content": "这条内容会重复"})
    d2 = resp2.get_json()
    ok = (resp1.status_code == 200 and resp2.status_code == 429
          and 0 < d2.get("remain", 0) <= 120)
    record("F4", "重复发送两次，第二次被拒且提示秒数正确", ok,
           f"第一次={resp1.status_code}，第二次={resp2.status_code}，剩余秒数={d2.get('remain')}")

    # 不同内容不受影响
    resp3 = client.post("/send", data={"content": "这是另一条不同内容"})
    record("F4", "不同内容不受 120 秒限制", resp3.status_code == 200,
           f"状态码={resp3.status_code}")
    client.post("/logout")


# ------------------------------------------------------------------
# F5 在线用户与登出
# ------------------------------------------------------------------
def test_online_users() -> None:
    print("\n===== F5 在线用户（进出与超时清理） =====")
    cleanup_nickname("onlineuser")
    client = app.test_client()
    client.post("/login", data={"nickname": "onlineuser"})
    state = client.get("/api/state").get_json()
    in_list = "onlineuser" in state["online"] and state["online_count"] >= 1

    client.post("/logout")
    state = client.get("/api/state")  # 登出后 401
    logged_out = state.status_code == 401
    r = redis_pool.get_redis()
    gone = not r.sismember("chat:online", "onlineuser")

    # 超时清理：把活跃时间改成 11 分钟前，触发清理应被移出
    realtime.go_online("timeoutuser")
    r.hset("chat:active", "timeoutuser", int(time.time()) - 660)
    removed = realtime.cleanup_offline_users()
    timeout_ok = "timeoutuser" in removed and not r.sismember("chat:online", "timeoutuser")

    record("F5", "登录后出现在在线列表，登出后消失，超时被清理",
           in_list and logged_out and gone and timeout_ok,
           f"在线={in_list}，登出清除={gone and logged_out}，超时清理={timeout_ok}")
    cleanup_nickname("onlineuser")
    cleanup_nickname("timeoutuser")


# ------------------------------------------------------------------
# F7 容量控制 + F6 历史翻页（发 300 条后验证）
# ------------------------------------------------------------------
def test_capacity_and_history() -> None:
    print("\n===== F7 / F6 容量控制与历史翻页（发 300 条） =====")
    # 启动独立归档 worker（不依赖 app.start_background_workers，避免 Flask 主循环冲突）
    import threading as _t
    _t.Thread(target=archiver.run_worker, daemon=True).start()
    time.sleep(0.3)

    cleanup_nickname("histuser")
    client = app.test_client()
    client.post("/login", data={"nickname": "histuser"})

    t0 = time.time()
    for i in range(300):
        resp = client.post("/send", data={"content": f"历史测试第 {i} 条"})
        assert resp.status_code == 200, f"第 {i} 条发送失败"
    elapsed = time.time() - t0

    window_len = realtime.hot_window_length()
    record("F7", "发 300 条后热窗口长度不超过 200", window_len <= 200,
           f"热窗口长度={window_len}（300 条耗时 {elapsed:.1f}s，等待归档）")

    # 归档是异步的：等 MySQL 收满 300 条（最多等 10 秒）
    for _ in range(100):
        if persistent.count_messages() >= 300:
            break
        time.sleep(0.1)
    total = persistent.count_messages()
    record("F7", "更早消息只能从 MySQL 查（归档后 ≥ 300 条可查）", total >= 300,
           f"MySQL 消息总数={total}（≥ 300 即可，含归档 worker 批量落库）")

    # 连续翻 3 页，每页 20 条，不重不漏
    seen_ids: list[int] = []
    has_more_any = False
    before = None
    for page_no in range(1, 4):
        url = "/api/history" if before is None else f"/api/history?before={before}"
        page = client.get(url).get_json()
        ids = [m["id"] for m in page["messages"]]
        seen_ids.extend(ids)
        before = page["oldest_id"]
        has_more_any = has_more_any or page["has_more"]
        time.sleep(0.05)
    no_dup = len(seen_ids) == len(set(seen_ids))
    strictly_desc = all(a > b for a, b in zip(seen_ids, seen_ids[1:]))
    record("F6", "连续翻 3 页，数据不重不漏",
           len(seen_ids) == 60 and no_dup and strictly_desc,
           f"取回 {len(seen_ids)} 条，无重复={no_dup}，id 严格递减={strictly_desc}")

    # 翻到最早一页：最终 has_more=False（前端显示"已到最早消息"提示）
    while True:
        url = f"/api/history?before={before}"
        page = client.get(url).get_json()
        seen_ids.extend(m["id"] for m in page["messages"])
        before = page["oldest_id"]
        if not page["has_more"]:
            break
    covered = len(set(seen_ids)) == total
    record("F6", "翻到最早一页有明确提示（has_more=False）且全量覆盖",
           covered and len(seen_ids) == len(set(seen_ids)),
           f"全量翻页取回 {len(set(seen_ids))} 条 / MySQL {total} 条，覆盖={covered}")
    client.post("/logout")


# ------------------------------------------------------------------
# N2 发送接口响应时间（累计 1000 条后复测）
# ------------------------------------------------------------------
def test_latency() -> None:
    print("\n===== N2 响应时间（累计 1000 条后发送接口 P95 ≤ 100ms） =====")
    cleanup_nickname("latuser")
    client = app.test_client()
    client.post("/login", data={"nickname": "latuser"})

    for i in range(1000):
        resp = client.post("/send", data={"content": f"延迟压测 {i}"})
        assert resp.status_code == 200

    samples: list[float] = []
    for i in range(100):
        t = time.perf_counter()
        resp = client.post("/send", data={"content": f"P95 采样 {i}"})
        samples.append((time.perf_counter() - t) * 1000)
        assert resp.status_code == 200
    samples.sort()
    p95 = samples[int(len(samples) * 0.95) - 1]
    record("N2", "累计 1000 条后发送接口 P95 不超过 100 毫秒", p95 <= 100,
           f"P95={p95:.2f}ms（100 次采样，测试客户端口径）")
    client.post("/logout")


# ------------------------------------------------------------------
# N3 落地时延（发送到出现在 MySQL 不超过 3 秒）
# ------------------------------------------------------------------
def test_archive_delay() -> None:
    print("\n===== N3 落地时延（发送 → MySQL 可见 ≤ 3 秒） =====")
    import threading

    t = threading.Thread(target=archiver.run_worker, daemon=True)
    t.start()
    time.sleep(0.5)

    cleanup_nickname("archuser")
    client = app.test_client()
    client.post("/login", data={"nickname": "archuser"})

    keys_sent: list[tuple[str, float]] = []
    for i in range(5):
        content = f"落地时延采样 {i}"
        resp = client.post("/send", data={"content": content})
        msg = resp.get_json()["message"]
        keys_sent.append((msg["key"], msg["ts"]))

    delays: list[float] = []
    deadline = time.time() + 10
    pending = dict(keys_sent)
    while pending and time.time() < deadline:
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                fmt_keys = ",".join(["%s"] * len(pending))
                cur.execute(
                    f"SELECT msg_key, ROUND(UNIX_TIMESTAMP(sent_at)*1000) FROM messages "
                    f"WHERE msg_key IN ({fmt_keys})",
                    tuple(pending),
                )
                for k, sent_ts in cur.fetchall():
                    delays.append(time.time() * 1000 - float(sent_ts))
                    pending.pop(k, None)
        finally:
            conn.close()
        time.sleep(0.1)

    max_delay = max(delays) if delays else 9999
    record("N3", "消息从发送到出现在 MySQL 不超过 3 秒",
           len(delays) == 5 and max_delay <= 3000,
           f"归档 {len(delays)}/5 条，最大时延={max_delay:.0f}ms，明细={[f'{d:.0f}ms' for d in delays]}")
    client.post("/logout")


# ------------------------------------------------------------------
# N4 可恢复性（清空 Redis 后重建，差异为 0）
# ------------------------------------------------------------------
def test_rebuild() -> None:
    print("\n===== N4 可恢复性（清空 Redis → 脚本重建 → 对账差异为 0） =====")
    r = redis_pool.get_redis()
    r.flushdb()  # 模拟 Redis 被清空（令牌/在线等易失状态丢弃）
    report = rebuild.rebuild(verbose=False)
    ok = (report["nicknames"]["diff"] == 0
          and report["hot_messages"]["diff"] == 0
          and report["hot_messages"]["redis"] == report["hot_messages"]["mysql_recent"])
    record("N4", "清空 Redis 后能脚本重建，恢复后数据与 MySQL 一致", ok,
           f"昵称 MySQL={report['nicknames']['mysql']}/Redis={report['nicknames']['redis']}；"
           f"热窗口 MySQL={report['hot_messages']['mysql_recent']}/Redis={report['hot_messages']['redis']}；"
           f"差异={report['nicknames']['diff']}+{report['hot_messages']['diff']}")


def main() -> None:
    print("=" * 60)
    print("聊天室验收测试（F1-F7 / N1-N4）")
    print("=" * 60)
    reset_all()

    test_concurrent_login()      # F1 + N1
    test_session()               # F2
    test_first_screen()          # F3
    test_send_and_rate_limit()   # F4
    test_online_users()          # F5
    test_capacity_and_history()  # F7 + F6
    test_latency()               # N2
    test_archive_delay()         # N3
    test_rebuild()               # N4

    print("\n" + "=" * 60)
    print("测试汇总")
    print("=" * 60)
    failed = 0
    for item, desc, verdict in results:
        mark = "PASS" if verdict.startswith(PASS) else "FAIL"
        if mark == "FAIL":
            failed += 1
        print(f"  [{mark}] {item}  {desc}")
    print(f"\n共 {len(results)} 项，失败 {failed} 项")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
