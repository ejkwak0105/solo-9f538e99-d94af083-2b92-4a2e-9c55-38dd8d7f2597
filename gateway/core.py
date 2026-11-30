"""Gateway core: admission quota, single shared h2 connection, failover.

Staging policy (bodies retained for possible retransmission):
  * A body is staged at admission, bounded by `staging_cap_bytes`. If the cap
    cannot fit it right now the *new* package waits; an oversized single
    package is rejected before this (see app layer).
  * While a package is in flight on a connection that could still fail over
    (i.e. not the final endpoint) its body stays staged.
  * The body is released as soon as retransmission is no longer needed:
      - a receipt arrived (archived), or
      - GOAWAY says stream_id <= last_stream_id (already processed by the
        old endpoint; we only keep waiting for its receipt), or
      - the package's final allowed attempt has been sent (it was sent to
        the last endpoint, or its one retransmission is done), or
      - the package is resolved "unknown" (connection lost, no receipt).
  * `peak_bytes` is the high-water mark of staged bytes.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import dataclass, field

from .h2client import H2ClientConnection

log = logging.getLogger("gateway.core")


@dataclass
class PackageRecord:
    seq: int
    doc_id: str
    body: bytes
    future: asyncio.Future
    size: int = 0
    sha256: str = ""
    state: str = "queued"          # queued|inflight|archived|unknown
    staged: bool = False
    retransmitted: bool = False
    endpoint: str | None = None
    stream_id: int | None = None
    conn: H2ClientConnection | None = None
    receipt: dict | None = None
    receipt_buf: bytearray = field(default_factory=bytearray)
    note: str | None = None

    def describe(self) -> dict:
        return {
            "seq": self.seq,
            "id": self.doc_id,
            "size": self.size,
            "sha256": self.sha256,
            "state": self.state,
            "staged": self.staged,
            "retransmitted": self.retransmitted,
            "endpoint": self.endpoint,
            "stream_id": self.stream_id,
            "note": self.note,
        }


class GatewayCore:
    def __init__(self, endpoints: list[tuple[str, str, int]],
                 staging_cap_bytes: int):
        if not endpoints:
            raise ValueError("at least one endpoint required")
        self.endpoints = endpoints
        self.endpoint_index = 0
        self.cap = staging_cap_bytes

        self.staged_bytes = 0
        self.peak_bytes = 0
        self._cond = asyncio.Condition()

        self.active: H2ClientConnection | None = None
        self.conns: list[H2ClientConnection] = []
        self._active_ready = asyncio.Event()
        self._failover_task: asyncio.Task | None = None
        self._pending_retransmit: list[PackageRecord] = []

        self.records: dict[int, PackageRecord] = {}
        self._seq = 0
        self.exhausted = False

        # Reset coordination. While a reset task is running (or the last
        # reset's reconnect failed) admission is paused: new uploads fail
        # fast with 503 instead of racing the reconnect or triggering a
        # failover to the standby endpoint.
        self._reset_task: asyncio.Task | None = None
        self._reset_broken = False
        # Optional test seam: extra delay before the reset reconnect, which
        # keeps admission paused for an observable window. None in production.
        self.reset_reconnect_delay: float | None = None

    # ------------------------------------------------------------ lifecycle
    async def start(self):
        await self._connect_current()

    async def _connect_current(self):
        name, host, port = self.endpoints[self.endpoint_index]
        conn = H2ClientConnection(
            self, name, host, port, self.endpoint_index,
            is_final_endpoint=(self.endpoint_index == len(self.endpoints) - 1))
        try:
            await conn.connect()
        except Exception:
            # Never leave a half-open connection (or its reader task)
            # registered nowhere.
            await conn.close()
            raise
        self.conns.append(conn)
        self.active = conn
        self._active_ready.set()

    async def close(self):
        for conn in self.conns:
            await conn.close()

    def _reset_in_progress(self) -> bool:
        return self._reset_task is not None and not self._reset_task.done()

    @property
    def admission_paused(self) -> bool:
        """True while a reset is running, or after a failed reset until the
        operator's next reset attempt succeeds."""
        return self._reset_in_progress() or self._reset_broken

    async def reset(self):
        """Drill reset, safe to call concurrently.

        The first call drives the reset and returns when the reconnect
        succeeds. Overlapping calls do not start a second reconnect: they
        get a busy error (HTTP 503 at the API layer) while the single reset
        is still running, and may retry. A failed reconnect raises as well;
        the gateway then stays paused until a later reset succeeds.
        """
        if self._reset_task is not None and not self._reset_task.done():
            raise RuntimeError("a reset is already in progress")
        self._reset_task = asyncio.create_task(self._do_reset())
        task = self._reset_task
        try:
            await task
        finally:
            if self._reset_task is task:
                self._reset_task = None

    async def _do_reset(self):
        # Assume broken until the reconnect actually succeeds: admission
        # stays paused for the whole reset, and also across a failure.
        self._reset_broken = True

        # 1. A reset is the only authority while it runs: stop any failover
        #    so it cannot reconnect to the standby endpoint underneath us.
        if self._failover_task is not None and not self._failover_task.done():
            self._failover_task.cancel()
            try:
                await self._failover_task
            except (asyncio.CancelledError, Exception):
                pass
            self._failover_task = None

        # 2. Detach every stream first so a late receipt cannot resolve a
        #    record that the reset is about to answer with "unknown".
        old_conns, self.conns = self.conns, []
        self.active = None
        self._active_ready.clear()
        for conn in old_conns:
            conn.streams.clear()
        self._pending_retransmit.clear()

        # 3. Every upload without an archival conclusion (quota-waiting,
        #    staged, in-flight, retransmit-pending) becomes "unknown".
        for rec in list(self.records.values()):
            if rec.state not in ("archived", "unknown"):
                self._resolve_unknown(rec, "gateway reset")

        # 4. Tear down all h2 connections (old and new endpoint alike).
        for conn in old_conns:
            await conn.close()

        # 5. Forget the ledger and zero all staging accounting.
        self.records.clear()
        self._seq = 0
        self.staged_bytes = 0
        self.peak_bytes = 0
        self.endpoint_index = 0
        self.exhausted = False
        async with self._cond:
            self._cond.notify_all()

        # 6. Reconnect exactly once, to the first endpoint. On failure the
        #    paused/broken state is kept so the operator can retry.
        if self.reset_reconnect_delay:
            await asyncio.sleep(self.reset_reconnect_delay)
        try:
            await self._connect_current()
        except Exception as exc:
            log.warning("reset reconnect failed (%s); gateway stays paused "
                        "until the next reset succeeds", exc)
            raise
        self._reset_broken = False
        log.info("reset complete: connected to %s, ledger cleared",
                 self.active.endpoint_name)

    # ------------------------------------------------------------- staging
    async def _stage(self, rec: PackageRecord):
        async with self._cond:
            while self.staged_bytes + rec.size > self.cap:
                # Temporarily insufficient quota: new packages wait here.
                # A reset resolves the record and notifies us, so a package
                # still waiting for staging quota is cancelled, never sent.
                await self._cond.wait()
                if rec.future.done():
                    return
            if rec.future.done():
                return
            self.staged_bytes += rec.size
            rec.staged = True
            if self.staged_bytes > self.peak_bytes:
                self.peak_bytes = self.staged_bytes

    def _release(self, rec: PackageRecord):
        if rec.staged:
            rec.staged = False
            self.staged_bytes -= rec.size
            asyncio.create_task(self._notify())

    async def _notify(self):
        async with self._cond:
            self._cond.notify_all()

    # -------------------------------------------------------------- submit
    async def submit(self, doc_id: str, body: bytes) -> dict:
        # The gateway stops taking new uploads as soon as a reset starts
        # (and after a failed reset until the next one succeeds).
        if self.admission_paused:
            raise RuntimeError(
                "gateway is resetting; uploads are temporarily unavailable")
        self._seq += 1
        rec = PackageRecord(
            seq=self._seq, doc_id=doc_id, body=body,
            future=asyncio.get_event_loop().create_future(),
            size=len(body), sha256=hashlib.sha256(body).hexdigest())
        self.records[rec.seq] = rec

        await self._stage(rec)
        if rec.future.done():
            # A reset resolved this package while it waited for quota.
            return rec.future.result()
        try:
            while True:
                conn = await self._wait_active()
                try:
                    await conn.send_package(rec)
                    break
                except RuntimeError:
                    # Connection turned unusable just before the send; the
                    # package never touched a stream, so try the new one.
                    continue
            rec.state = "inflight"
            rec.endpoint = conn.endpoint_name
            if conn.is_final_endpoint:
                # Final attempt sent: no retransmission will ever happen,
                # so the body no longer needs to be retained.
                self._release(rec)
        except Exception as exc:
            self._release(rec)
            rec.state = "unknown"
            rec.note = f"send failed: {exc}"
            if not rec.future.done():
                rec.future.set_result(self._result(rec))
        return await rec.future

    async def _wait_active(self) -> H2ClientConnection:
        while True:
            if self.admission_paused:
                # Reset owns the connections now: do not trigger failover.
                raise RuntimeError(
                    "gateway is resetting; uploads are temporarily unavailable")
            if self.exhausted:
                raise RuntimeError("no receiver endpoint available")
            conn = self.active
            if conn is not None and conn.usable:
                return conn
            self._active_ready.clear()
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())
            await self._active_ready.wait()

    # ------------------------------------------------------------- failover
    async def _failover(self):
        conn = self.active
        if conn is None or not conn.usable:
            if self.endpoint_index + 1 >= len(self.endpoints):
                # Nowhere to fail over to: queued retransmissions -> unknown.
                for rec in self._pending_retransmit:
                    self._resolve_unknown(rec, "no further endpoint")
                self._pending_retransmit.clear()
                self.exhausted = True
                self._active_ready.set()
                return
            self.endpoint_index += 1
            await self._connect_current()
            conn = self.active
        pending, self._pending_retransmit = self._pending_retransmit, []
        for rec in pending:
            try:
                await conn.send_package(rec)
                rec.state = "inflight"
                rec.endpoint = conn.endpoint_name
                self._release(rec)  # the one allowed retransmission is done
                log.info("retransmitted seq=%d id=%s -> %s stream=%d",
                         rec.seq, rec.doc_id, conn.endpoint_name,
                         rec.stream_id)
            except Exception as exc:
                self._resolve_unknown(rec, f"retransmit failed: {exc}")

    # ----------------------------------------------- callbacks from h2client
    def on_receipt(self, conn: H2ClientConnection, stream_id: int,
                   payload: bytes | None):
        rec = conn.streams.pop(stream_id, None)
        if rec is None:
            log.warning("receipt for unknown stream %d from %s",
                        stream_id, conn.endpoint_name)
            return
        if payload is None:
            # Stream reset by the receiver: nothing definitive known.
            self._resolve_unknown(rec, "stream reset by receiver")
            return
        try:
            rec.receipt = json.loads(payload.decode())
        except (ValueError, UnicodeDecodeError):
            rec.receipt = {"raw": payload[:64].hex()}
        rec.state = "archived"
        rec.endpoint = conn.endpoint_name
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    def on_goaway(self, conn: H2ClientConnection, last_stream_id: int):
        if self._reset_in_progress():
            # A reset has detached this connection and owns everything now;
            # reacting to its shutdown frames would start a stray failover.
            return
        conn.draining = True
        conn.goaway_last = last_stream_id
        log.info("GOAWAY from %s last_stream_id=%d",
                 conn.endpoint_name, last_stream_id)
        can_retransmit = self.endpoint_index + 1 < len(self.endpoints)
        for sid, rec in list(conn.streams.items()):
            if sid > last_stream_id and not rec.retransmitted \
                    and can_retransmit:
                # In flight but not processed by the old endpoint:
                # retransmit once, with the original body, to the new one.
                rec.retransmitted = True
                conn.streams.pop(sid, None)
                self._pending_retransmit.append(rec)
            else:
                # stream_id <= last_stream_id: already processed, only the
                # receipt is pending -> body no longer needed for a resend.
                # (Also covers streams we may not retransmit again.)
                self._release(rec)
        if conn is self.active:
            self.active = None
            self._active_ready.clear()
        # A reset owns reconnection; never fail over while it runs or while
        # the gateway is paused after a failed reset.
        if self.admission_paused:
            return
        if self._pending_retransmit or self.active is None:
            if self._failover_task is None or self._failover_task.done():
                self._failover_task = asyncio.create_task(self._failover())

    def on_disconnect(self, conn: H2ClientConnection):
        conn.closed = True
        if self._reset_in_progress():
            # The reset already detached/closed this connection; its reader
            # task winding down must not start a stray failover.
            return
        for sid, rec in list(conn.streams.items()):
            # Connection lost and no receipt: archive result is unknown.
            self._resolve_unknown(
                rec, f"connection to {conn.endpoint_name} lost before receipt")
        conn.streams.clear()
        if conn in self.conns and conn is self.active:
            self.active = None
            self._active_ready.clear()
            # A failed reset keeps the gateway paused: it alone owns the
            # next reconnect, so no failover may be spawned.
            if not self.admission_paused:
                if self._failover_task is None or self._failover_task.done():
                    self._failover_task = asyncio.create_task(self._failover())

    # -------------------------------------------------------------- resolve
    def _resolve_unknown(self, rec: PackageRecord, note: str):
        rec.state = "unknown"
        rec.note = note
        self._release(rec)
        if not rec.future.done():
            rec.future.set_result(self._result(rec))

    @staticmethod
    def _result(rec: PackageRecord) -> dict:
        out = {
            "id": rec.doc_id,
            "seq": rec.seq,
            "status": rec.state,
            "sha256": rec.sha256,
            "size": rec.size,
            "retransmitted": rec.retransmitted,
        }
        if rec.state == "archived":
            out["endpoint"] = rec.endpoint
            out["stream_id"] = rec.stream_id
            out["receipt"] = rec.receipt
        if rec.note:
            out["note"] = rec.note
        return out

    # --------------------------------------------------------------- stats
    def stats(self) -> dict:
        return {
            "staging": {
                "current_bytes": self.staged_bytes,
                "peak_bytes": self.peak_bytes,
                "cap_bytes": self.cap,
            },
            "reset": {
                "in_progress": self._reset_in_progress(),
                "broken": self._reset_broken,
                "admission_paused": self.admission_paused,
            },
            "active_endpoint": (self.active.endpoint_name
                                if self.active else None),
            "endpoint_index": self.endpoint_index,
            "connections": [c.describe() for c in self.conns],
            "packages": {str(seq): rec.describe()
                         for seq, rec in self.records.items()},
        }
