"""端到端测试：真实 PG 16（pgserver 内嵌）+ FastAPI ASGI in-process 调用。

覆盖需求点：
1. 只查与时段相交的月表、含起不含止、最多 12 个自然月、N 1~100 参数校验；
2. 挂接中/待完成/已摘下三种状态都查；摘除切换中不漏读、不重复；
3. 单月等锁 800ms 退让，等锁时不持有其他月表锁（查 pg_locks 验证）；
4. 缺表/超时仍返回已查到记录；
5. 查全判定：不足 N 条必须查全时段；够 N 条时仅缺查月都早于第 N 条才算查全；
6. 原有在线/归档查询保持可用。
"""
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, __file__.rsplit("/", 1)[0])
import local_pg  # noqa: E402

import psycopg  # noqa: E402

PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def month_bounds(main, offset_from_current):
    """返回相对本月偏移 offset 个月的 (month_str, lower_iso, upper_iso, lower_dt, upper_dt)。"""
    now = datetime.now(timezone.utc)
    cur = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    total = cur.month - 1 + offset_from_current
    low = cur.replace(year=cur.year + total // 12, month=total % 12 + 1)
    up = main.add_months(low, 1)
    return low.strftime("%Y-%m"), low.isoformat(), up.isoformat(), low, up


def wait_state(client, month, want, tries=60):
    for _ in range(tries):
        st = client.get("/api/state").json()
        states = {p["month"]: p["state"] for p in st["partitions"]}
        archives = {a["month"] for a in st["archives"]}
        got = states.get(month, "detached" if month in archives else "missing")
        if got == want:
            return True
        time.sleep(0.5)
    return False


def main_run():
    srv, dsn = local_pg.start_server()
    # 必须在 DSN 环境变量就绪后再导入 main（模块导入时读取 DATABASE_URL）
    import main  # noqa: E402
    from fastapi.testclient import TestClient  # noqa: E402

    print("DSN:", dsn)
    # 与应用 lifespan 等价的初始化（确保本月分区兜底逻辑跑过）
    with main.connect() as c:
        main.ensure_current_partition(c)
    client = TestClient(main.app)

    old_m, old_s, old_e, old_lo, old_hi = month_bounds(main, -1)
    cur_m, cur_s, cur_e, cur_lo, cur_hi = month_bounds(main, 0)
    older_m, older_s, older_e, older_lo, older_hi = month_bounds(main, -2)
    print(f"旧月={old_m} 本月={cur_m} 更早(不存在)={older_m}")

    # 补写本月数据，保证各网关都有 ERROR
    r = client.post("/api/logs/generate", json={"count": 900})
    check("写入本月日志成功", r.status_code == 200, r.text)

    # ------------------------------------------------ 1. 基础追溯与参数校验
    print("\n[1] 基础追溯 / 参数校验")
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 20})
    check("跨两月追溯 200", r.status_code == 200, r.text)
    d = r.json()
    check("默认查全 complete=true", d["complete"] is True)
    check("返回条数=min(N,实际)", d["returned"] == len(d["rows"]) == 20)
    check("涉及 2 个自然月", d["query"]["months_in_range"] == 2)
    check("两个月表均已扫描", all(m["scanned"] for m in d["months"]), str(d["months"]))
    check("按 ts,id 倒序",
          all((d["rows"][i]["ts"], d["rows"][i]["id"]) >=
              (d["rows"][i + 1]["ts"], d["rows"][i + 1]["id"])
              for i in range(len(d["rows"]) - 1)))
    check("只含 ERROR 且网关匹配",
          all(x["level"] == "ERROR" and x["gateway"] == "gw-0" for x in d["rows"]))

    r = client.get("/api/logs/errors", params={
        "gateway": "gw-1", "start": old_s, "end": cur_e, "limit": 0})
    check("N=0 被拒 422", r.status_code == 422)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-1", "start": old_s, "end": cur_e, "limit": 101})
    check("N=101 被拒 422", r.status_code == 422)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-1", "start": "2020-01-01T00:00:00Z",
        "end": cur_e, "limit": 20})
    check("超过 12 个自然月 400", r.status_code == 400 and "12" in r.json()["detail"], r.text)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-1", "start": cur_e, "end": old_s, "limit": 20})
    check("起止颠倒 400", r.status_code == 400)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-1", "start": "2026-10-01T00:00:00",
        "end": "2026-10-02T00:00:00", "limit": 20})
    check("无时区时间戳 400", r.status_code == 400)
    r = client.get("/api/logs/errors", params={
        "gateway": "", "start": old_s, "end": cur_e, "limit": 20})
    check("空网关 422", r.status_code == 422)

    # ------------------------------------------------ 2. 含起不含止 + 只查相交月表
    print("\n[2] 含起不含止 / 只查相交月表")
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": cur_s, "end": cur_e, "limit": 100})
    d = r.json()
    check("仅相交本月被扫描", [m["month"] for m in d["months"]] == [cur_m], str(d["months"]))
    check("全部行 ts >= 本月起点", all(x["ts"] >= cur_s for x in d["rows"]))
    mid = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": cur_s, "end": mid, "limit": 100})
    d = r.json()
    check("含起不含止：ts < end", all(x["ts"] < mid for x in d["rows"]), f"end={mid}")
    with main.connect() as c:
        truth = c.execute(
            f'SELECT id FROM "{main.part_name(cur_m)}" WHERE gateway=%s AND level=\'ERROR\' '
            "AND ts >= %s AND ts < %s ORDER BY ts DESC, id DESC LIMIT 100",
            ("gw-0", cur_s, mid)).fetchall()
    check("结果与直接 SQL 完全一致", [x["id"] for x in d["rows"]] == [t["id"] for t in truth])

    # ------------------------------------------------ 3. 缺表与查全判定
    print("\n[3] 缺表处理与查全判定")
    # 选一个没有任何日志的网关，保证返回 0 条（不足 N），用于验证“查全时段”规则
    empty_gw = "gw-ghost"
    r = client.get("/api/logs/errors", params={
        "gateway": empty_gw, "start": older_s, "end": cur_e, "limit": 100})
    d = r.json()
    check("覆盖 3 个月（含不存在的更早月）", d["query"]["months_in_range"] == 3)
    miss = [m for m in d["months"] if m["month"] == older_m][0]
    check("缺表月标记 missing + 原因", (not miss["scanned"]) and miss["state"] == "missing"
          and miss["reason"])
    check("不足 N 条且有缺查 → complete=false", d["complete"] is False and d["returned"] == 0)
    check("缺表月列入影响结论", any(g["month"] == older_m for g in d["blocking_gaps"]))
    check("其他两个月照常完成扫描",
          [m for m in d["months"] if m["scanned"]].__len__() == 2)

    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": older_s, "end": cur_e, "limit": 5})
    d = r.json()
    check("够 N 条且缺查月上界早于第 N 条 → complete=true",
          d["complete"] is True, str(d["blocking_gaps"]))
    check("all_gaps 仍保留缺表记录", any(g["month"] == older_m for g in d["all_gaps"]))
    check("blocking_gaps 为空", d["blocking_gaps"] == [])

    # 缺查月落在窗口最近端（不存在的未来月），其下界晚于一切真实行 → 必然影响结论
    fut_m, fut_s, fut_e, _, _ = month_bounds(main, 1)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": cur_s, "end": fut_e, "limit": 5})
    d = r.json()
    check("未来缺表月上界晚于第 N 条 → complete=false", d["complete"] is False)
    check("未来缺表月列入影响结论", any(g["month"] == fut_m for g in d["blocking_gaps"]))

    # ------------------------------------------------ 4. 占锁 800ms 退让 + 不持其他月表锁
    print("\n[4] 月表占锁：800ms 退让 / 查全判定 / 锁纪律")
    r = client.post("/api/simulate/table-lock", json={"month": old_m, "seconds": 120})
    check("发起旧月独占占锁", r.status_code == 200, r.text)
    time.sleep(1.5)

    t0 = time.time()
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 100})
    elapsed = time.time() - t0
    d = r.json()
    old_info = [m for m in d["months"] if m["month"] == old_m][0]
    cur_info = [m for m in d["months"] if m["month"] == cur_m][0]
    check("占锁月缺查且原因为等锁超时", (not old_info["scanned"]) and "800" in old_info["reason"],
          str(old_info))
    check("等锁耗时=800ms", old_info["lock_wait_ms"] == 800, str(old_info))
    check("总耗时只比 800ms 略多（没有死等）", elapsed < 3.0, f"{elapsed:.2f}s")
    check("本月照常查到", cur_info["scanned"])

    # 锁纪律：扫描期间 error_scan 会话任一时刻持有的 gateway_logs* 关系锁
    # 至多只能有一张月表（即当前正在查/正在等的那张），绝不能同时挂着其他月表的锁。
    seen_locks = []
    stop = threading.Event()

    def sample_locks():
        with psycopg.connect(dsn, autocommit=True,
                             row_factory=psycopg.rows.dict_row) as mon:
            while not stop.is_set():
                rows = mon.execute(
                    "SELECT l.relation::regclass::text AS tbl, mode FROM pg_locks l "
                    "JOIN pg_stat_activity a ON a.pid = l.pid "
                    "WHERE a.application_name = %s AND l.relation IS NOT NULL",
                    (main.ERROR_SCAN_APP_NAME,)).fetchall()
                if rows:
                    seen_locks.append({(r["tbl"], r["mode"]) for r in rows})
                time.sleep(0.02)

    th = threading.Thread(target=sample_locks)
    th.start()
    client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 100})
    stop.set()
    th.join()
    held_tables = [{t for t, _ in s if t.startswith(main.PARENT)} for s in seen_locks]
    multi = [s for s in held_tables if len(s) > 1]
    check("扫描会话任一时刻最多只持有一张月表的锁（等锁时不持其他月表锁）",
          not multi, str(multi[:3]))
    check("采样中出现过对月表的 AccessShareLock",
          any(mode == "AccessShareLock" for s in seen_locks for _, mode in s),
          str(seen_locks[:3]))

    # 占锁 + 无数据网关：必然不足 N，缺查月即影响结论（验证“不足 N 必须查全时段”）
    r = client.get("/api/logs/errors", params={
        "gateway": empty_gw, "start": old_s, "end": cur_e, "limit": 2})
    d = r.json()
    check("占锁 + 不足 N → complete=false 且旧月影响结论",
          d["complete"] is False and d["returned"] == 0
          and any(g["month"] == old_m for g in d["blocking_gaps"]))

    # 占锁 + 有数据网关且 N 很小：对“本月”占锁——本月上界晚于任何真实行，
    # 而第 N 条必然落在更早的旧月 → 缺查月晚于第 N 条，必须判定影响结论
    client.post("/api/simulate/table-lock/cancel")  # 先释放旧月锁
    time.sleep(1)
    r = client.post("/api/simulate/table-lock", json={"month": cur_m, "seconds": 60})
    check("发起本月独占占锁", r.status_code == 200, r.text)
    time.sleep(1.5)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 2})
    d = r.json()
    check("本月占锁 + N=2 → complete=false 且本月列入影响结论",
          d["complete"] is False and any(g["month"] == cur_m for g in d["blocking_gaps"]),
          str(d["blocking_gaps"]))
    client.post("/api/simulate/table-lock/cancel")
    time.sleep(1)
    r = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 20})
    d = r.json()
    check("释放后恢复 complete=true", d["complete"] is True and
          all(m["scanned"] for m in d["months"]))

    # ------------------------------------------------ 5. 摘除全流程中追溯不漏不重
    print("\n[5] DETACH CONCURRENTLY 切换中追溯（挂接/待完成/已摘下都查）")
    client.post("/api/simulate/long-query", json={"seconds": 120})
    time.sleep(1.5)
    # limit=100（接口上限）取窗口内最近 100 条，摘除前后结果集必须逐 id 一致
    before = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 100}).json()
    id_before = sorted(x["id"] for x in before["rows"])
    check("基线结果集为 100 条", len(id_before) == 100, str(len(id_before)))

    client.post(f"/api/detach/{old_m}")
    check("摘除进入待完成", wait_state(client, old_m, "pending"))
    pend = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 100}).json()
    check("待完成状态仍直查到旧月",
          [m for m in pend["months"] if m["month"] == old_m][0]["scanned"])
    check("待完成期间结果集与切换前一致（不漏不重）",
          sorted(x["id"] for x in pend["rows"]) == id_before)
    check("待完成期间 complete=true", pend["complete"] is True)

    client.post("/api/simulate/long-query/cancel")
    check("摘除完成进入已摘下", wait_state(client, old_m, "detached"))
    after = client.get("/api/logs/errors", params={
        "gateway": "gw-0", "start": old_s, "end": cur_e, "limit": 100}).json()
    det_info = [m for m in after["months"] if m["month"] == old_m][0]
    check("已摘下仍直查归档月表", det_info["scanned"] and det_info["state"] == "detached")
    check("摘下后结果集仍一致（不漏不重）",
          sorted(x["id"] for x in after["rows"]) == id_before)
    check("无重复 id", len(after["rows"]) == len({x["id"] for x in after["rows"]}))

    # 与“父表 + 归档表手工合并”的真值核对（父表此时已不含旧月）：
    # 追溯接口返回窗口内最近 100 条，真值取合并后按 ts,id 倒序的前 100 条
    with main.connect() as c:
        t_old = c.execute(
            f'SELECT id, ts FROM "{main.part_name(old_m)}" '
            "WHERE gateway=%s AND level='ERROR' AND ts >= %s AND ts < %s",
            ("gw-0", old_lo, cur_hi)).fetchall()
        t_cur = c.execute(
            f"SELECT id, ts FROM {main.PARENT} "
            "WHERE gateway=%s AND level='ERROR' AND ts >= %s AND ts < %s",
            ("gw-0", old_lo, cur_hi)).fetchall()
    merged = sorted(t_old + t_cur, key=lambda r: (r["ts"], r["id"]), reverse=True)[:100]
    truth_ids = sorted(r["id"] for r in merged)
    check("与父表+归档手工合并真值一致（前 100 条）",
          sorted(x["id"] for x in after["rows"]) == truth_ids,
          f"{len(after['rows'])} vs {len(truth_ids)}")

    # ------------------------------------------------ 6. 原有在线/归档查询保留
    print("\n[6] 原有在线 / 归档查询回归")
    r = client.get("/api/logs/online", params={"limit": 5})
    check("在线查询仍可用", r.status_code == 200 and len(r.json()["rows"]) == 5)
    r = client.get(f"/api/logs/archive/{old_m}", params={"limit": 5})
    check("归档查询仍可用（已摘下月表）", r.status_code == 200 and
          r.json()["state"] == "detached" and len(r.json()["rows"]) == 5)
    r = client.get("/api/state")
    check("状态接口正常", r.status_code == 200)

    # 复位要求无待完成摘除、无残留占锁；先确认目录收敛再复位
    check("复位前无待完成分区",
          all(not p["state"] == "pending" for p in r.json()["partitions"]))
    r = client.post("/api/reset")
    check("复位接口仍可用（旧月重新挂接）",
          r.status_code == 200 and
          main.part_name(old_m) in r.json()["reattached"], r.text)

    print(f"\n==== 结果: PASS={PASS} FAIL={FAIL} ====")
    srv.cleanup()
    return FAIL


if __name__ == "__main__":
    sys.exit(1 if main_run() else 0)
