"""发布入口（网关）：把工单转发给 Kubernetes Service 的 Ready 后端。

关键规则（本演练的考核点）：
  * 名单来源是 EndpointSlice 的 List/Watch；同一 (IP, port) 跨分片去重，
    在任一分片 Ready 即为可用端点。
  * Watch 断线从最后已应用的 resourceVersion 续接；410 则重新 List。
  * 重列期间没有“完整名单”，新工单必须等待；选路时限到期 -> 503，
    且事后绝不补发（网关不缓存、不重试 503 的工单）。
  * 已经转发出去的工单照常等待后端回执，不受重列影响。
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .purge import BackendTarget, PurgeManager, parse_targets
from .tracker import EndpointTracker

MOCK_APISERVER = os.environ.get("MOCK_APISERVER_URL", "http://mock-apiserver:8000")
# 演练的全部固定后端（实收核对/清空的目标），与 EndpointSlice 名单无关：
# 后端即使被从分片摘下，网关也照查它的实收、清空也要它确认。
BACKEND_TARGETS: List[BackendTarget] = parse_targets(
    os.environ.get("BACKEND_TARGETS", "backend-a:8000,backend-b:8000")
)

app = FastAPI(title="order-ingress-gateway")
tracker = EndpointTracker(MOCK_APISERVER)

_watch_task: Optional[asyncio.Task] = None
_forward_client: Optional[httpx.AsyncClient] = None
_purge: Optional[PurgeManager] = None
# 503 工单只做计数留痕，绝不保留单据本身用于补发
_metrics = {"accepted": 0, "rejected_relist_timeout": 0, "rejected_no_endpoint": 0, "forward_errors": 0}


class OrderRequest(BaseModel):
    order_no: str
    detail: str = ""
    # 选路时限（秒）：从网关收到单子开始计时，仅用于“等名单/选端点”阶段
    routing_deadline_seconds: float = Field(default=3.0, gt=0, le=60.0)
    # 让后端慢处理，验证已转发工单照常等回执
    backend_delay: float = 0.0


@app.on_event("startup")
async def _startup() -> None:
    global _watch_task, _forward_client, _purge
    _forward_client = httpx.AsyncClient()
    _purge = PurgeManager(_forward_client, BACKEND_TARGETS)

    async def _run_tracker() -> None:
        try:
            await tracker.run()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - 后台循环必须留痕，不能静默死掉
            logging.getLogger("gateway").exception("endpoint tracker 任务异常退出")

    _watch_task = asyncio.create_task(_run_tracker())


@app.on_event("shutdown")
async def _shutdown() -> None:
    await tracker.stop()
    if _watch_task:
        _watch_task.cancel()
    if _forward_client:
        await _forward_client.aclose()


# ---------------------------------------------------------------------------
# 工单入口
# ---------------------------------------------------------------------------
@app.post("/orders")
async def submit_order(order: OrderRequest) -> JSONResponse:
    deadline = time.monotonic() + order.routing_deadline_seconds

    # 1) 重列期间：等待完整名单。到期即 503，不缓存、不补发。
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not await tracker.wait_until_usable(remaining):
        _metrics["rejected_relist_timeout"] += 1
        return JSONResponse(
            status_code=503,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "reason": "endpoint list unavailable (relisting) before routing deadline",
                "hint": "工单未转发，网关不缓存，不会事后补发",
            },
        )

    # 2) 选路：合并去重后的 Ready 端点轮询
    endpoint = await tracker.pick_endpoint()
    if endpoint is None:
        _metrics["rejected_no_endpoint"] += 1
        return JSONResponse(
            status_code=503,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "reason": "no ready endpoint",
            },
        )

    # 3) 转发。选路已完成，之后即使进入重列也照常等回执；失败不重试、不补发。
    ip, port = endpoint
    url = f"http://{ip}:{port}/orders"
    payload = order.model_dump()
    started = time.monotonic()
    assert _forward_client is not None
    try:
        resp = await _forward_client.post(url, json=payload, timeout=httpx.Timeout(30.0))
        body = resp.json()
    except httpx.HTTPError as exc:
        _metrics["forward_errors"] += 1
        return JSONResponse(
            status_code=502,
            content={
                "accepted": False,
                "order_no": order.order_no,
                "endpoint": {"ip": ip, "port": port},
                "reason": f"forward failed: {exc!r}",
                "hint": "转发失败不重试、不补发",
            },
        )
    _metrics["accepted"] += 1
    return JSONResponse(
        status_code=resp.status_code,
        content={
            **body,
            "gateway": {
                "endpoint": {"ip": ip, "port": port},
                "routing_elapsed_ms": round((time.monotonic() - started) * 1000, 1),
            },
        },
    )


# ---------------------------------------------------------------------------
# 观测与控制面（网页使用；控制面只是代理到 mock-apiserver）
# ---------------------------------------------------------------------------
@app.get("/status")
async def status() -> Dict[str, Any]:
    snap = await tracker.snapshot()
    return {"tracker": snap, "metrics": dict(_metrics)}


@app.get("/mock/state")
async def mock_state() -> Dict[str, Any]:
    assert _forward_client is not None
    resp = await _forward_client.get(f"{MOCK_APISERVER}/control/state", timeout=10.0)
    return resp.json()


async def _proxy_control(path: str, payload: Dict[str, Any]) -> JSONResponse:
    assert _forward_client is not None
    resp = await _forward_client.post(
        f"{MOCK_APISERVER}/control/{path}", json=payload, timeout=15.0
    )
    return JSONResponse(status_code=resp.status_code, content=resp.json())


@app.post("/mock/shard")
async def ctl_shard(payload: Dict[str, Any]):
    return await _proxy_control("shard", payload)


@app.post("/mock/remove")
async def ctl_remove(payload: Dict[str, Any]):
    return await _proxy_control("remove", payload)


@app.post("/mock/disconnect")
async def ctl_disconnect():
    return await _proxy_control("disconnect", {})


@app.post("/mock/trigger-410")
async def ctl_410():
    return await _proxy_control("trigger-410", {})


@app.post("/mock/relist-delay")
async def ctl_delay(payload: Dict[str, Any]):
    return await _proxy_control("relist-delay", payload)


@app.post("/mock/reset")
async def ctl_reset():
    return await _proxy_control("reset", {})


# ---------------------------------------------------------------------------
# 后端实收记录（目标是演练的固定后端名单，与 EndpointSlice 名单无关）
# ---------------------------------------------------------------------------
@app.get("/backends/records")
async def backend_records() -> Dict[str, Any]:
    """实收核对：永远查询演练的全部固定后端。

    被摘除的后端照样查；查不到的后端带 error 字段，网页据此标出
    「暂不可查」。响应里附带当前清空会话状态（未确认的一端）。
    """
    snap = await tracker.snapshot()
    ready = {(ep["ip"], ep["port"]) for ep in snap["readyEndpoints"]}
    assert _forward_client is not None

    async def fetch(t: BackendTarget) -> Dict[str, Any]:
        base: Dict[str, Any] = {
            "address": t.address,
            "in_ready_set": (t.host, t.port) in ready,
        }
        try:
            resp = await _forward_client.get(f"{t.base_url}/records", timeout=5.0)
            if resp.status_code != 200:
                return {**base, "backend": t.address,
                        "error": f"HTTP {resp.status_code}"}
            return {**base, **resp.json(), "address": t.address}
        except httpx.HTTPError as exc:
            return {**base, "backend": t.address, "error": repr(exc)}

    results = await asyncio.gather(*(fetch(t) for t in BACKEND_TARGETS))
    return {
        "backends": list(results),
        "purge": await _purge.status() if _purge else None,
    }


@app.post("/backends/records/reset")
async def backend_records_reset(payload: Optional[Dict[str, Any]] = None) -> JSONResponse:
    """清空实收记录（两端确认制）。

    body 均可选：
      {}                         清空全部演练后端；有未完成会话时续办这次清空
      {"backend": "host:port"}   只清 / 续办指定后端
      {"new_session": true}      放弃未完成的会话，重新取水位开新会话

    全部目标确认才 ok=true；任一端失联或回执丢失都会挂在 pending 里，
    会话保留（水位不前进），恢复后用同样水位继续，新到的单不受影响。
    """
    assert _purge is not None
    payload = payload or {}
    only = [str(payload["backend"])] if payload.get("backend") else None
    result = await _purge.purge(only=only, fresh=bool(payload.get("new_session")))
    if result.get("completed") and result.get("covers_all"):
        for key in _metrics:
            _metrics[key] = 0
    status_code = 200 if "error" not in result else 422
    return JSONResponse(status_code=status_code, content=result)


# ---------------------------------------------------------------------------
# 静态网页
# ---------------------------------------------------------------------------
_STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(_STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")
