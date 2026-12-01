"""实收清空会话管理（两端确认制）。

一次「清空实收」= 一个会话（session）：
  * 目标是演练的全部固定后端（或值班员指定的单个后端），与 EndpointSlice
    名单无关——被摘除的后端照样要确认；
  * 会话为每个目标固定一个水位（该后端的 max_seq）：首次联系上该后端时
    取定，之后无论续办几次都不前进 —— 清空生效后到达的新单一律保留；
  * 每次尝试都是 POST /records/reset {"upto_seq": 水位}，幂等：清空回执
    丢失后重试不会误删水位之后的新单；
  * 全部目标确认后会话结束；任一端失联/失败则该端挂起，会话保留，
    恢复后用同样的水位继续这次清空。
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import httpx


@dataclass(frozen=True)
class BackendTarget:
    host: str
    port: int

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"


def parse_targets(raw: str) -> List[BackendTarget]:
    """解析 "host:port,host:port" 形式的后端名单。"""
    out: List[BackendTarget] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        host, sep, port = item.rpartition(":")
        if not sep:
            host, port = item, "8000"
        out.append(BackendTarget(host.strip(), int(port)))
    return out


class PurgeManager:
    def __init__(self, client: httpx.AsyncClient, targets: List[BackendTarget]) -> None:
        self._client = client
        self._targets: Dict[str, BackendTarget] = {t.address: t for t in targets}
        self._session: Optional[Dict[str, Any]] = None
        self._lock = asyncio.Lock()
        self._session_seq = 0

    @property
    def all_addresses(self) -> List[str]:
        return sorted(self._targets)

    def known(self, address: str) -> bool:
        return address in self._targets

    async def status(self) -> Optional[Dict[str, Any]]:
        async with self._lock:
            return self._snapshot_locked()

    def _snapshot_locked(self) -> Optional[Dict[str, Any]]:
        s = self._session
        if s is None:
            return None
        return {
            "id": s["id"],
            "started_at": s["started_at"],
            "targets": list(s["targets"]),
            "watermarks": dict(s["watermarks"]),
            "confirmed": dict(s["confirmed"]),
            "pending": [a for a in s["targets"] if not s["confirmed"][a]],
            "attempts": s["attempts"],
            "covers_all": set(s["targets"]) == set(self._targets),
        }

    async def purge(
        self, only: Optional[List[str]] = None, fresh: bool = False
    ) -> Dict[str, Any]:
        """发起/继续一次清空。

        only=None 表示全部已知后端；fresh=True 放弃未完成的会话重新取水位。
        返回 ok=本次涉及的目标是否全部确认；completed=会话是否整体完成。
        """
        async with self._lock:
            if fresh:
                self._session = None
            want = sorted(set(only)) if only else self.all_addresses
            unknown = [a for a in want if a not in self._targets]
            if unknown:
                return {
                    "ok": False,
                    "completed": False,
                    "error": f"unknown backend(s): {unknown}",
                    "known": self.all_addresses,
                    "pending": [],
                    "attempted": {},
                    "session": self._snapshot_locked(),
                }
            session = self._session
            if session is None:
                self._session_seq += 1
                session = {
                    "id": self._session_seq,
                    "started_at": time.time(),
                    "targets": [],
                    "watermarks": {},
                    "confirmed": {},
                    "attempts": 0,
                }
                self._session = session
            # 续办/扩大：本次新涉及的目标并入会话，水位留待首次联系上时固定
            for addr in want:
                if addr not in session["targets"]:
                    session["targets"].append(addr)
                    session["watermarks"][addr] = None
                    session["confirmed"][addr] = False
            todo = [a for a in want if not session["confirmed"][a]]
            session["attempts"] += 1
            results = await asyncio.gather(*(self._attempt(session, a) for a in todo))
            attempted = {r["address"]: r for r in results}
            done_want = all(session["confirmed"][a] for a in want)
            completed = bool(session["targets"]) and all(session["confirmed"].values())
            snapshot = self._snapshot_locked()
            covers_all = (
                snapshot["covers_all"] if snapshot else set(want) == set(self._targets)
            )
            if completed:
                self._session = None
            return {
                "ok": done_want,
                "completed": completed,
                "covers_all": covers_all,
                "pending": snapshot["pending"] if snapshot else [],
                "attempted": attempted,
                "session": snapshot,
            }

    async def _attempt(self, session: Dict[str, Any], address: str) -> Dict[str, Any]:
        """对单个目标执行一次清空尝试（先固定水位，再按水位幂等清空）。"""
        target = self._targets[address]
        out: Dict[str, Any] = {"address": address, "confirmed": False}
        watermark = session["watermarks"].get(address)
        if watermark is None:
            # 首次联系上才固定水位：清空生效前到达的单都在水位之内
            try:
                resp = await self._client.get(f"{target.base_url}/records", timeout=5.0)
                if resp.status_code != 200:
                    out["error"] = f"取水位失败：HTTP {resp.status_code}"
                    return out
                watermark = int(resp.json().get("max_seq", 0))
                session["watermarks"][address] = watermark
            except Exception as exc:  # noqa: BLE001 - 失败原因要带回给网页
                out["error"] = f"取水位失败：{exc!r}"
                return out
        try:
            resp = await self._client.post(
                f"{target.base_url}/records/reset",
                json={"upto_seq": watermark},
                timeout=5.0,
            )
            body: Dict[str, Any] = resp.json()
        except Exception as exc:  # noqa: BLE001 - 失联/回执丢失都按未确认处理
            out["error"] = f"清空请求失败：{exc!r}"
            return out
        if resp.status_code == 200 and body.get("ok"):
            session["confirmed"][address] = True
            out["confirmed"] = True
            out["reply"] = body
        else:
            out["error"] = f"HTTP {resp.status_code}: {body}"
        return out
