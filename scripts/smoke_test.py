#!/usr/bin/env python3
"""端到端冒烟测试（仅用标准库）。

覆盖：
  T1 基线轮询：两个 Ready 端点轮流接单
  T2 跨分片去重：同一 (IP,port) 出现在两个分片，摘除一个分片后仍可接单；
     全部摘除后 503
  T3 任一分片 Ready 即接单：片0 NotReady + 片1 Ready => 仍转发
  T4 Watch 断线：从最后已应用 RV 续接，断线期间的变更续接后生效
  T5 410 + 拖慢重列：选路时限到期 => 503；重列完成后核对后端从未收到该单（不补发）
  T6 已转发工单：重列期间照常等后端回执
  T7 实收核对与名单解耦：后端被摘除后实收仍可查；失联后端被标出
  T8 清空两端确认制：一端失败不报完成；期间工单照常转发；恢复后续办，
     清空生效后到达的新单保留
  T9 清空回执丢失：单端清空可续办，重试幂等不伤新单，且不影响另一端
用法: python3 smoke_test.py [gateway_base_url]
"""
from __future__ import annotations

import json
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:18080"
PASS, FAIL = 0, 0
RESULTS: list[str] = []


def call(method: str, path: str, payload: dict | None = None, timeout: float = 15.0):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        RESULTS.append(f"  PASS  {name} {detail}")
    else:
        FAIL += 1
        RESULTS.append(f"  FAIL  {name} {detail}")


def wait_synced(timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if st["tracker"]["hasSynced"] and not st["tracker"]["relisting"]:
            return st
        time.sleep(0.2)
    raise RuntimeError("gateway never synced")


def shard(name: str, ip: str, port: int, ready: bool) -> None:
    call("POST", "/mock/shard", {
        "name": name,
        "endpoints": [{"addresses": [ip], "conditions": {"ready": ready}}],
        "ports": [{"port": port, "protocol": "TCP"}],
    })


def remove(name: str) -> None:
    call("POST", "/mock/remove", {"name": name})


def order(no: str, deadline: float = 3.0, backend_delay: float = 0.0, timeout: float = 20.0):
    return call("POST", "/orders", {
        "order_no": no, "detail": "smoke",
        "routing_deadline_seconds": deadline, "backend_delay": backend_delay}, timeout=timeout)


def records() -> dict:
    _, rec = call("GET", "/backends/records")
    out = {}
    for b in rec["backends"]:
        if "error" not in b:
            out[b["backend"]] = [r["order_no"] for r in b.get("records", [])]
    return out


def direct(addr: str, method: str, path: str, payload: dict | None = None,
           timeout: float = 8.0):
    """绕过网关直连某个后端（故障注入用）。"""
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        f"http://{addr}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def backend_addrs() -> list[str]:
    """演练全部后端的 address（host:port），含暂不可查的。"""
    _, rec = call("GET", "/backends/records")
    return [b["address"] for b in rec["backends"]]


def backend_map() -> dict:
    """后端名 -> address（要求此刻后端都可查）。"""
    _, rec = call("GET", "/backends/records")
    return {b["backend"]: b["address"] for b in rec["backends"] if "error" not in b}


def set_fault(addr: str, mode: str) -> None:
    code, body = direct(addr, "POST", "/fault", {"mode": mode})
    if code != 200:
        raise RuntimeError(f"set_fault {addr} {mode} -> {code} {body}")


def reset_all() -> None:
    # 先尽力解除后端故障注入，避免上一个用例的残留影响本用例
    for addr in backend_addrs():
        try:
            direct(addr, "POST", "/fault", {"mode": "none"})
        except Exception:
            pass
    call("POST", "/mock/reset", {})
    # new_session：放弃可能残留的清空会话，重新取水位清到当前时刻
    call("POST", "/backends/records/reset", {"new_session": True})
    time.sleep(0.6)


def main() -> int:
    print(f"== 冒烟测试 against {BASE} ==")
    # 等待网关就绪
    for _ in range(50):
        try:
            wait_synced()
            break
        except Exception:
            time.sleep(0.3)
    reset_all()
    wait_synced()

    # ---------------- T1 基线轮询 ----------------
    print("T1 基线轮询")
    for i in range(4):
        code, body = order(f"T1-{i}")
        check(f"T1-{i} 200", code == 200, str(body.get("gateway", {}).get("endpoint")))
    rec = records()
    total = sum(len(v) for v in rec.values())
    check("T1 四单全部被后端实收", total == 4, str(rec))
    check("T1 两个后端都收到单", len(rec) == 2 and all(len(v) == 2 for v in rec.values()), str(rec))

    # ---------------- T2 跨分片摘除 ----------------
    print("T2 跨分片端点摘除与去重")
    reset_all(); wait_synced()
    # 把同一个端点 A:18082 同时放进两个分片
    shard("orders-shard-0", "127.0.0.1", 18082, True)
    shard("orders-shard-1", "127.0.0.1", 18082, True)
    time.sleep(0.4)
    _, st = call("GET", "/status")
    ready = st["tracker"]["readyEndpoints"]
    check("T2 同一 IP:port 跨分片只算一个端点", len(ready) == 1 and ready[0]["port"] == 18082, str(ready))
    code, _ = order("T2-DEDUP")
    check("T2 去重后仍可接单", code == 200)
    # 摘除其中一个分片：另一个分片仍 Ready，必须继续接单
    remove("orders-shard-1")
    time.sleep(0.4)
    _, st = call("GET", "/status")
    check("T2 摘除一个分片后端点仍在",
          len(st["tracker"]["readyEndpoints"]) == 1, str(st["tracker"]["readyEndpoints"]))
    code, _ = order("T2-AFTER-REMOVE-1")
    check("T2 摘除单分片后仍 200", code == 200)
    # 摘除最后一个分片：无端点 -> 503
    remove("orders-shard-0")
    time.sleep(0.4)
    code, body = order("T2-NO-ENDPOINT")
    check("T2 全部摘除后 503", code == 503, body.get("reason", ""))
    rec = records()
    check("T2 503 工单未出现在任何后端",
          all("T2-NO-ENDPOINT" not in v for v in rec.values()), str(rec))

    # ---------------- T3 任一分片 Ready 即可 ----------------
    print("T3 任一分片 Ready 即接单")
    reset_all(); wait_synced()
    shard("orders-shard-0", "127.0.0.1", 18082, False)  # 片0 NotReady
    shard("orders-shard-1", "127.0.0.1", 18082, True)   # 片1 Ready
    time.sleep(0.4)
    _, st = call("GET", "/status")
    check("T3 合并名单包含该端点", len(st["tracker"]["readyEndpoints"]) == 1)
    code, _ = order("T3-ONE-READY")
    check("T3 仍转发成功", code == 200)
    # 两个分片都 NotReady -> 503
    shard("orders-shard-1", "127.0.0.1", 18082, False)
    time.sleep(0.4)
    code, _ = order("T3-NONE-READY")
    check("T3 全 NotReady 时 503", code == 503)

    # ---------------- T4 Watch 断线续接 ----------------
    print("T4 Watch 断线从最后 RV 续接")
    reset_all()
    st = wait_synced()
    rv_before = st["tracker"]["appliedResourceVersion"]
    code, _ = call("POST", "/mock/disconnect", {})
    check("T4 断开接口 200", code == 200)
    # 断线期间改分片（事件留在 mock 的 history 里）
    shard("orders-shard-0", "127.0.0.1", 18082, True)
    time.sleep(1.5)
    _, st = call("GET", "/status")
    check("T4 重连次数增加", st["tracker"]["watchReconnectCount"] >= 1,
          f"reconnect={st['tracker']['watchReconnectCount']}")
    check("T4 续接后 RV 推进且超过断线前",
          st["tracker"]["appliedResourceVersion"] > rv_before,
          f"{rv_before} -> {st['tracker']['appliedResourceVersion']}")
    code, _ = order("T4-RECONNECTED")
    check("T4 续接后工单正常", code == 200)

    # ---------------- T5 410 + 拖慢重列，到期 503 不补发 ----------------
    print("T5 410 重列期间工单到期 503 且不补发")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 6})
    call("POST", "/backends/records/reset", {})
    # 触发 410，网关立即进入重列（List 被拖慢 6 秒）
    call("POST", "/mock/trigger-410", {})
    time.sleep(0.5)
    _, st = call("GET", "/status")
    check("T5 网关进入 relisting", st["tracker"]["relisting"] is True)
    # 选路时限 1.5 秒 < 重列耗时 6 秒
    t0 = time.monotonic()
    code, body = order("T5-EXPIRED", deadline=1.5)
    elapsed = time.monotonic() - t0
    check("T5 到期返回 503", code == 503, body.get("reason", ""))
    check("T5 大约在选路时限附近失败", 1.2 < elapsed < 2.5, f"elapsed={elapsed:.2f}s")
    # 等重列完成
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        _, st = call("GET", "/status")
        if not st["tracker"]["relisting"]:
            break
        time.sleep(0.3)
    check("T5 重列最终完成", st["tracker"]["relisting"] is False,
          f"rv={st['tracker']['appliedResourceVersion']}")
    time.sleep(0.5)
    rec = records()
    check("T5 重列完成后后端从未收到过期工单（无补发）",
          all("T5-EXPIRED" not in v for v in rec.values()), str(rec))
    # 关闭延迟，恢复环境
    call("POST", "/mock/relist-delay", {"seconds": 0})
    # 重列后新单恢复正常
    code, _ = order("T5-RECOVERED")
    check("T5 重列后新单 200", code == 200)

    # ---------------- T6 已转发工单照常等回执 ----------------
    print("T6 重列期间已转发工单照常回执")
    reset_all(); wait_synced()
    call("POST", "/mock/relist-delay", {"seconds": 5})
    box: dict = {}

    def send_slow() -> None:
        box["code"], box["body"] = order("T6-INFLIGHT", deadline=3.0, backend_delay=2.5, timeout=15.0)

    th = threading.Thread(target=send_slow)
    th.start()
    time.sleep(0.6)  # 等单子转发出去
    call("POST", "/mock/trigger-410", {})  # 转发后才开始重列
    th.join(timeout=15)
    check("T6 慢后端工单在重列期间仍拿到 200 回执",
          box.get("code") == 200, str(box.get("body")))
    rec = records()
    check("T6 后端确实实收",
          any("T6-INFLIGHT" in v for v in rec.values()), str(rec))
    call("POST", "/mock/relist-delay", {"seconds": 0})
    reset_all()

    # ---------------- T7 摘除后端后实收仍可查、失联被标出 ----------------
    print("T7 摘除 B 后实收仍可查、失联后端被标出")
    reset_all(); wait_synced()
    names = backend_map()
    b_addr = names["backend-b"]
    b_port = int(b_addr.rsplit(":", 1)[1])
    for i in range(4):
        order(f"T7-{i}")
    rec = records()
    check("T7 前置：两后端都有实收",
          len(rec.get("backend-a", [])) >= 1 and len(rec.get("backend-b", [])) >= 1,
          str(rec))
    b_seen = list(rec["backend-b"])
    # 从 EndpointSlice 摘除 B（初始名单里 B 在 orders-shard-1）
    remove("orders-shard-1")
    time.sleep(0.5)
    _, st = call("GET", "/status")
    check("T7 B 已不在 Ready 名单",
          all(e["port"] != b_port for e in st["tracker"]["readyEndpoints"]),
          str(st["tracker"]["readyEndpoints"]))
    rec = records()
    check("T7 摘除后仍能查到 B 已收工单", rec.get("backend-b") == b_seen, str(rec))
    # B 失联（故障注入）：网关侧必须标出，而不是静默漏掉
    set_fault(b_addr, "offline")
    _, raw = call("GET", "/backends/records")
    entry = [b for b in raw["backends"] if b["address"] == b_addr][0]
    check("T7 失联后端被标出（error）", "error" in entry, str(entry))
    check("T7 失联后端的记录不被丢弃性展示",
          all(b["address"] != b_addr or "count" not in b for b in raw["backends"]), "")
    set_fault(b_addr, "none")
    _, raw = call("GET", "/backends/records")
    entry = [b for b in raw["backends"] if b["address"] == b_addr][0]
    check("T7 恢复后实收重新可查",
          "error" not in entry and entry["count"] == len(b_seen), str(entry))

    # ---------------- T8 清空两端确认 + 失联续办 + 新单保留 ----------------
    print("T8 清空需两端确认；失联可续办；生效后新单保留")
    reset_all(); wait_synced()
    names = backend_map()
    b_addr = names["backend-b"]
    old_orders = {"T8-0", "T8-1", "T8-2", "T8-3"}
    for no in sorted(old_orders):
        order(no)
    rec = records()
    check("T8 前置：两后端都有实收",
          len(rec.get("backend-a", [])) >= 1 and len(rec.get("backend-b", [])) >= 1,
          str(rec))
    # B 清空执行失败（模拟失联/故障）
    set_fault(b_addr, "fail_reset")
    _, res = call("POST", "/backends/records/reset", {})
    check("T8 一端失败时整体不报完成", res.get("ok") is False, str(res.get("pending")))
    check("T8 未确认端是 B", res.get("pending") == [b_addr], str(res.get("pending")))
    rec = records()
    check("T8 A 已被清空",
          all(no not in old_orders for no in rec.get("backend-a", [])), str(rec))
    check("T8 B 旧单仍在（未确认）",
          any(no in old_orders for no in rec.get("backend-b", [])), str(rec))
    # 清空未完成期间，工单照常转发（确保 B 也收到新单）
    got_new_on_b = False
    for i in range(8):
        code, _ = order(f"T8-DURING-{i}")
        if code != 200:
            break
        rec = records()
        if any(no.startswith("T8-DURING") for no in rec.get("backend-b", [])):
            got_new_on_b = True
            break
    check("T8 清空期间工单照常转发到 B", got_new_on_b, str(rec))
    # 会话挂起状态对网页可见
    _, raw = call("GET", "/backends/records")
    check("T8 清空会话挂起且 B 未确认",
          bool(raw.get("purge")) and b_addr in raw["purge"]["pending"],
          str(raw.get("purge")))
    # B 恢复，续办同一次清空（水位不变）
    set_fault(b_addr, "none")
    _, res = call("POST", "/backends/records/reset", {})
    check("T8 恢复后续办完成",
          res.get("ok") is True and res.get("completed") is True, str(res.get("pending")))
    rec = records()
    check("T8 续办后旧单已清",
          all(no not in old_orders for no in rec.get("backend-b", [])), str(rec))
    check("T8 清空生效期间新到的单被保留",
          any(no.startswith("T8-DURING") for no in rec.get("backend-b", [])), str(rec))
    _, raw = call("GET", "/backends/records")
    check("T8 会话已结束", raw.get("purge") is None, str(raw.get("purge")))

    # ---------------- T9 回执丢失 + 单端清空 ----------------
    print("T9 清空回执丢失可续办；单端清空不影响另一端")
    reset_all(); wait_synced()
    names = backend_map()
    b_addr = names["backend-b"]
    for i in range(4):
        order(f"T9-{i}")
    rec = records()
    check("T9 前置：B 有实收", len(rec.get("backend-b", [])) >= 1, str(rec))
    a_before = list(rec.get("backend-a", []))
    # B 执行清空但回执丢失
    set_fault(b_addr, "reset_then_fail")
    _, res = call("POST", "/backends/records/reset", {"backend": b_addr})
    check("T9 回执丢失时报未确认",
          res.get("ok") is False and res.get("pending") == [b_addr], str(res))
    rec = records()
    check("T9 B 实际已执行清空", rec.get("backend-b") == [], str(rec))
    check("T9 单端清空不影响 A", rec.get("backend-a") == a_before, str(rec))
    # 清空生效后 B 收到新单
    got_new = False
    for i in range(8):
        order(f"T9-NEW-{i}")
        rec = records()
        if any(no.startswith("T9-NEW") for no in rec.get("backend-b", [])):
            got_new = True
            break
    check("T9 清空生效后 B 收到新单", got_new, str(rec))
    # 恢复回执，续办同一端：重试幂等，不伤不到水位之后的新单
    set_fault(b_addr, "none")
    _, res = call("POST", "/backends/records/reset", {"backend": b_addr})
    check("T9 续办后确认完成", res.get("ok") is True, str(res))
    rec = records()
    check("T9 续办不清新单（水位幂等）",
          any(no.startswith("T9-NEW") for no in rec.get("backend-b", [])), str(rec))
    _, raw = call("GET", "/backends/records")
    check("T9 会话已结束", raw.get("purge") is None, str(raw.get("purge")))
    reset_all()

    print("\n".join(RESULTS))
    print(f"\n合计: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
