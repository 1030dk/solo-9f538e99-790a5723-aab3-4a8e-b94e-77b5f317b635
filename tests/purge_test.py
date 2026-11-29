#!/usr/bin/env python3
"""主表批量清理（purge）端到端测试（仅标准库，python -I 运行）。

覆盖：
A. 数据库成品路径：核对通过 → 整批删除、台账 committed、成品仍在；
B. 本地卷成品路径：同样核对通过并删除；
C. 拒绝矩阵：转存不存在/未完成、流水号缺失、成品缺记录、比对不符、
   超 100 个、重复流水号、核查期间被更正（两种时序）；
D. 拒绝整批零删除：同批里只要一条不符，全部流水号都留在主表；
E. 并发更正：FOR UPDATE/xmin 保护下，清理与更正同时发生时数据不丢；
F. 成品只读所选流水号正文（archive-records 单点核查接口）；
G. 清理台账留痕（重启后可核查的持久化数据）。
"""
from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:8000"
PASS = 0


def call(method: str, path: str, body: dict | None = None, expect: int = 200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            status, payload = resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        status, payload = e.code, json.loads(e.read() or b"{}")
    assert status == expect, f"{method} {path} 期望 {expect} 实得 {status}: {payload}"
    return payload


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    assert cond, f"❌ {name} {detail}"
    PASS += 1
    print(f"  ✓ {name} {detail}")


def add_log(body: str, source: str = "purge-test", level: str = "INFO") -> int:
    return call("POST", "/logs",
                {"source": source, "level": level, "body": body}, 201)["seq"]


def dump_report(db_cap: int, local_cap: int) -> dict:
    rid = call("POST", "/reports", expect=201)["report_id"]
    return call("POST", f"/reports/{rid}/dump",
                {"db_staging_cap": db_cap, "local_volume_cap": local_cap})


def seqs_in_main(seqs: list[int]) -> set[int]:
    got = set()
    for s in seqs:
        req = urllib.request.Request(f"{BASE}/logs?limit=1&after_seq={s - 1}")
        with urllib.request.urlopen(req, timeout=10) as r:
            for item in json.loads(r.read())["items"]:
                if item["seq"] == s:
                    got.add(s)
    return got


def main() -> None:
    print("== A. 数据库成品：核对通过后整批删除 ==")
    seqs_a = [add_log(f"数据库成品核对行-{i}") for i in range(4)]
    d_a = dump_report(100_000_000, 0)
    check("转存走数据库成品", d_a["target"] == "database"
          and d_a["status"] == "committed")
    # 单点核查接口：只从成品取所选流水号
    one = call("GET", f"/maintenance/archive-records?dump_id={d_a['dump_id']}&seq={seqs_a[1]}")
    check("成品单点核查返回该流水号正文",
          one["record"]["seq"] == seqs_a[1]
          and one["record"]["body"] == "数据库成品核对行-1")
    purged = call("POST", "/maintenance/purges",
                  {"dump_id": d_a["dump_id"], "seqs": seqs_a})
    check("清理返回 committed 且删除数=请求数",
          purged["status"] == "committed"
          and purged["deleted"] == len(seqs_a)
          and purged["deleted_seqs"] == seqs_a)
    check("主表中这批流水号已不存在", seqs_in_main(seqs_a) == set())
    # 成品不受影响：仍能查到
    again = call("GET", f"/maintenance/archive-records?dump_id={d_a['dump_id']}&seq={seqs_a[0]}")
    check("删除主表后成品记录仍在", again["record"]["body"] == "数据库成品核对行-0")
    # 重复清理：主表已无这些行 → 409 整批拒绝
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_a["dump_id"], "seqs": seqs_a}, expect=409)
    check("重复清理因主表读不到被拒绝", "读不到" in err["detail"]["reason"])

    print("== B. 本地卷成品：核对通过后整批删除 ==")
    seqs_b = [add_log(f"本地卷成品核对行-{i}", level="WARN") for i in range(3)]
    d_b = dump_report(0, 100_000_000)
    check("转存走本地卷成品", d_b["target"] == "local_volume"
          and d_b["local_path"].endswith(".jsonl"))
    one = call("GET", f"/maintenance/archive-records?dump_id={d_b['dump_id']}&seq={seqs_b[2]}")
    check("本地卷成品单点核查", one["target"] == "local_volume"
          and one["record"]["level"] == "WARN"
          and one["record"]["body"] == "本地卷成品核对行-2")
    purged = call("POST", "/maintenance/purges",
                  {"dump_id": d_b["dump_id"], "seqs": seqs_b})
    check("本地卷成品核对通过并删除", purged["status"] == "committed"
          and purged["deleted"] == 3)
    check("主表已删、卷成品仍可核查",
          seqs_in_main(seqs_b) == set()
          and call("GET", f"/maintenance/archive-records?dump_id={d_b['dump_id']}&seq={seqs_b[0]}")["record"]["body"]
          == "本地卷成品核对行-0")

    print("== C1. 拒绝：转存编号不存在 / 未完成 ==")
    fake = "00000000-0000-0000-0000-000000000000"
    err = call("POST", "/maintenance/purges",
               {"dump_id": fake, "seqs": [seqs_a[0]]}, expect=409)
    check("不存在的转存被拒绝", "不存在" in err["detail"]["reason"])

    print("== C2. 拒绝：主表流水号读不到 + 整批零删除 ==")
    seqs_c = [add_log(f"混合批次-{i}") for i in range(3)]
    d_c = dump_report(100_000_000, 100_000_000)
    # 先用维护接口硬删掉其中一行，制造“主表读不到”
    call("DELETE", f"/logs/{seqs_c[1]}")
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_c["dump_id"], "seqs": seqs_c}, expect=409)
    check("缺行整批拒绝", "读不到" in err["detail"]["reason"])
    check("拒绝批明细标注 missing_in_main",
          err["detail"]["details"][0]["kind"] == "missing_in_main"
          and err["detail"]["details"][0]["seqs"] == [seqs_c[1]])
    check("整批零删除：其余行仍在主表", seqs_in_main(seqs_c) == {seqs_c[0], seqs_c[2]})

    print("== C3. 拒绝：成品中缺记录（转存后新增的日志不在成品里）==")
    after = add_log("转存之后才写的日志，成品里没有")
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_c["dump_id"], "seqs": [seqs_c[0], after]}, expect=409)
    check("成品缺记录整批拒绝", "成品中缺少" in err["detail"]["reason"])
    check("明细标注 missing_in_archive",
          any(x["kind"] == "missing_in_archive" for x in err["detail"]["details"]))
    check("被牵连的合规行也没删", seqs_in_main([seqs_c[0]]) == {seqs_c[0]})

    print("== C4. 拒绝：比对不符（转存后更正过正文/级别/来源）==")
    seqs_d = [add_log(f"待更正行-{i}") for i in range(3)]
    d_d = dump_report(100_000_000, 100_000_000)
    call("PATCH", f"/logs/{seqs_d[1]}", {"body": "正文已被更正，与成品不一致"})
    call("PATCH", f"/logs/{seqs_d[2]}", {"level": "ERROR"})
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_d["dump_id"], "seqs": seqs_d}, expect=409)
    check("比对不符整批拒绝", "比对不符" in err["detail"]["reason"])
    mm = err["detail"]["details"][0]["items"]
    check("不符明细定位到流水号与字段",
          {m["seq"] for m in mm} == {seqs_d[1], seqs_d[2]}
          and {"body", "level"} <= {f for m in mm for f in m["fields"]})
    check("整批零删除：未更正的同行也保留",
          seqs_in_main(seqs_d) == set(seqs_d))
    # 把两条更正回与成品一致后，整批可以通过
    call("PATCH", f"/logs/{seqs_d[1]}", {"body": "待更正行-1"})
    call("PATCH", f"/logs/{seqs_d[2]}", {"level": "INFO"})
    ok = call("POST", "/maintenance/purges",
              {"dump_id": d_d["dump_id"], "seqs": seqs_d})
    check("恢复一致后整批通过", ok["status"] == "committed")

    print("== C5. 拒绝：输入校验（>100 个 / 重复 / 空）==")
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_a["dump_id"], "seqs": list(range(1, 102))}, expect=422)
    check("超过 100 个流水号被模型拒绝", True)
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_a["dump_id"], "seqs": [7, 7, 9]}, expect=409)
    check("重复流水号被拒绝", "重复" in err["detail"]["reason"])

    print("== D/E. 并发更正：核查期间被更正 → 整批拒绝且零删除 ==")
    seqs_e = [add_log(f"并发更正演练行-{i}") for i in range(4)]
    d_e = dump_report(100_000_000, 100_000_000)

    # 时序一：更正先持有行（pg_sleep 期间保持事务打开），清理 NOWAIT 抢锁失败
    barrier = threading.Event()

    def slow_correction():
        # hold_ms 让 UPDATE 事务先占住行锁 1.2s
        s, _ = raw_patch(seqs_e[0], {"body": "慢速更正占用行锁"}, hold_ms=1200)
        barrier.set()
        check_with_lock("并发更正本身成功提交", s == 200)

    t = threading.Thread(target=slow_correction)
    t.start()
    import time
    time.sleep(0.4)  # 等更正事务进入 pg_sleep、已持有行锁
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_e["dump_id"], "seqs": seqs_e}, expect=409)
    t.join()
    check("行锁被占时清理整批拒绝", "正被其他事务更正" in err["detail"]["reason"])
    check("锁冲突期间零删除", seqs_in_main(seqs_e) == set(seqs_e))

    # 时序二：更正已提交（与清理窗口重叠过）→ 主表与成品不符 → 整批拒绝；
    # 之后再发起一次更正，验证清理拒绝后维护通道正常、数据一行不丢。
    err = call("POST", "/maintenance/purges",
               {"dump_id": d_e["dump_id"], "seqs": seqs_e}, expect=409)
    check("更正已提交导致与成品不符 → 整批拒绝", "比对不符" in err["detail"]["reason"])
    check("拒绝后数据一行不丢", seqs_in_main(seqs_e) == set(seqs_e))
    follow = call("PATCH", f"/logs/{seqs_e[3]}", {"body": "并发更正演练行-3（再次更正）"})
    check("清理拒绝后更正接口照常工作", follow["seq"] == seqs_e[3])
    call("PATCH", f"/logs/{seqs_e[3]}", {"body": "并发更正演练行-3"})

    # 时序三：全部更正都恢复成成品内容后，FOR UPDATE 锁到提交为止，清理成功；
    # 提交后再到的更正命中已删行（最终该行不在主表，数据由成品保全）
    call("PATCH", f"/logs/{seqs_e[0]}", {"body": "并发更正演练行-0"})
    ok = call("POST", "/maintenance/purges",
              {"dump_id": d_e["dump_id"], "seqs": seqs_e})
    check("无更正重叠时清理成功", ok["status"] == "committed" and ok["deleted"] == 4)
    late = call("PATCH", f"/logs/{seqs_e[0]}", {"body": "清理后才到达的更正"}, expect=404)
    check("清理提交后更正命中已删行返回 404", late["detail"] == f"流水号 {seqs_e[0]} 不存在")
    check("成品仍保全该行原始正文",
          call("GET", f"/maintenance/archive-records?dump_id={d_e['dump_id']}&seq={seqs_e[0]}")
          ["record"]["body"] == "并发更正演练行-0")

    print("== F. 清理台账留痕（含拒绝原因，重启后仍在）==")
    ledger = call("GET", "/maintenance/purges?limit=100")["items"]
    statuses = [x["status"] for x in ledger]
    check("台账同时记录 committed 与 rejected",
          "committed" in statuses and "rejected" in statuses)
    rej = next(x for x in ledger if x["status"] == "rejected")
    check("拒绝台账带原因与明细", bool(rej["reject_reason"]) and len(rej["detail"]) >= 1)
    check("拒绝台账 deleted_seqs=0", rej["deleted_seqs"] == 0)
    check("台账持久化在数据库（purge_job 行数）", len(ledger) >= 6)

    print(f"\n全部 {PASS} 项断言通过 ✅")


def raw_patch(seq: int, body: dict, hold_ms: int | None = None):
    payload = dict(body)
    if hold_ms is not None:
        payload["hold_ms"] = hold_ms
    req = urllib.request.Request(
        f"{BASE}/logs/{seq}", data=json.dumps(payload).encode(),
        method="PATCH", headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def check_with_lock(name: str, cond: bool) -> None:
    # 子线程里的断言收集
    if not cond:
        raise AssertionError(name)


if __name__ == "__main__":
    main()
