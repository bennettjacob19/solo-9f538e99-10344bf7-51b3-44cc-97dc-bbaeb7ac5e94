"""模拟 Service 后面的一个真实后端 Pod。

职责：
  POST /orders         收下工单，落一条实收记录，返回回执
  GET  /records        返回本后端实收的全部工单（含当前水位 max_seq）
  POST /records/reset  清空实收记录。带 upto_seq 时只清 seq <= upto_seq 的记录：
                       水位之后收到的新单一律保留，且重复调用幂等（清空回执
                       丢失后安全重试）。不带 upto_seq 为兼容旧用法，全清。
  GET/POST /fault      演练用故障注入：
                         none            正常
                         offline         /records* 暂不可查（/orders 照常收单）
                         fail_reset      清空执行失败（记录不动，返回 500）
                         reset_then_fail 清空已生效但回执丢失（返回 500）

注意：_seq 单调递增、清空后不回零——清空水位语义依赖它。
"""
from __future__ import annotations

import os
import threading
import time
from typing import Any, Dict, List, Optional

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel

BACKEND_NAME = os.environ.get("BACKEND_NAME", "unknown-backend")

app = FastAPI(title=f"backend-{BACKEND_NAME}")

_records: List[Dict[str, Any]] = []
_lock = threading.Lock()
_seq = 0

# 故障注入（演练台/测试用）
FAULT_MODES = ("none", "offline", "fail_reset", "reset_then_fail")
_fault_mode = "none"


class OrderIn(BaseModel):
    order_no: str
    # 工单内容，演练里只是透传的字符串
    detail: str = ""
    # 可选：让后端慢一点处理，用于验证“已转发的工单照常等回执”
    delay: float = 0.0


class ResetIn(BaseModel):
    # 只清 seq <= upto_seq 的记录；缺省（null）表示全部清空
    upto_seq: Optional[int] = None


class FaultIn(BaseModel):
    mode: str = "none"


@app.post("/orders")
async def receive_order(order: OrderIn) -> Dict[str, Any]:
    global _seq
    if order.delay > 0:
        time.sleep(order.delay)
    with _lock:
        _seq += 1
        record = {
            "seq": _seq,
            "received_at": time.time(),
            "backend": BACKEND_NAME,
            "order_no": order.order_no,
            "detail": order.detail,
        }
        _records.append(record)
    return {
        "accepted": True,
        "backend": BACKEND_NAME,
        "order_no": order.order_no,
        "received_at": record["received_at"],
    }


@app.get("/records")
async def get_records() -> Any:
    if _fault_mode == "offline":
        return JSONResponse(
            status_code=503,
            content={"ok": False, "backend": BACKEND_NAME,
                     "error": "fault-injection: offline（实收接口暂不可查）"},
        )
    with _lock:
        return {
            "backend": BACKEND_NAME,
            "count": len(_records),
            "max_seq": _seq,
            "records": list(_records),
        }


@app.post("/records/reset")
async def reset_records(body: Optional[ResetIn] = None) -> Any:
    if _fault_mode == "offline":
        return JSONResponse(
            status_code=503,
            content={"ok": False, "backend": BACKEND_NAME,
                     "error": "fault-injection: offline（实收接口暂不可查）"},
        )
    if _fault_mode == "fail_reset":
        # 清空执行失败：记录不动，调用方应视为“未确认”
        return JSONResponse(
            status_code=500,
            content={"ok": False, "backend": BACKEND_NAME,
                     "error": "fault-injection: fail_reset（清空未执行）"},
        )
    with _lock:
        before = len(_records)
        if body is None or body.upto_seq is None:
            _records.clear()
            cleared_upto = _seq
        else:
            _records[:] = [r for r in _records if r["seq"] > body.upto_seq]
            cleared_upto = body.upto_seq
        reply = {
            "ok": True,
            "backend": BACKEND_NAME,
            "cleared": before - len(_records),
            "cleared_upto_seq": cleared_upto,
            "remaining": len(_records),
            "max_seq": _seq,
        }
    if _fault_mode == "reset_then_fail":
        # 清空已生效，但回执丢失：调用方看到失败会重试，upto_seq 语义保证幂等
        return JSONResponse(
            status_code=500,
            content={"ok": False, "backend": BACKEND_NAME,
                     "error": "fault-injection: reset_then_fail（清空已生效，回执丢失）"},
        )
    return reply


@app.get("/fault")
async def get_fault() -> Dict[str, Any]:
    return {"backend": BACKEND_NAME, "mode": _fault_mode, "modes": list(FAULT_MODES)}


@app.post("/fault")
async def set_fault(f: FaultIn) -> Any:
    global _fault_mode
    if f.mode not in FAULT_MODES:
        return JSONResponse(
            status_code=422,
            content={"ok": False, "error": f"unknown mode {f.mode!r}",
                     "modes": list(FAULT_MODES)},
        )
    _fault_mode = f.mode
    return {"ok": True, "backend": BACKEND_NAME, "mode": _fault_mode}


@app.get("/healthz")
async def healthz() -> Dict[str, str]:
    return {"status": "ok", "backend": BACKEND_NAME}
