"""Reset-flow tests for the drill reset contract.

Covered rules:
  * admission pauses as soon as a reset starts: new uploads get 503 until
    the reset succeeds (and stay 503 after a failed reset until a retry
    succeeds);
  * overlapping reset calls start only one reconnect: the first drives it
    and returns 200, the rest get a busy 503 while it runs; a successful
    reset leaves exactly one h2 connection, to the old endpoint;
  * every upload without an archival conclusion (in flight or still waiting
    for staging quota) resolves "unknown" and is never sent;
  * a failed reconnect makes the reset return 503, keeps the gateway paused,
    and a later reset retries and restores service;
  * after a successful reset the ledger is empty and staging current/peak
    are zero.
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import httpx  # noqa: E402

from gateway.app import create_app  # noqa: E402
from gateway.core import GatewayCore  # noqa: E402
from receiver.server import ArchiveReceiver  # noqa: E402

KiB = 1024


async def wait_for(cond, timeout=5.0, interval=0.01):
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if cond():
            return True
        await asyncio.sleep(interval)
    return False


class Fixture:
    def __init__(self, cap=64 * KiB, old_delay_ms=0):
        self.cap = cap
        self.old_delay_ms = old_delay_ms

    async def __aenter__(self):
        self.old = ArchiveReceiver("receiver-old",
                                   process_delay_ms=self.old_delay_ms)
        self.new = ArchiveReceiver("receiver-new")
        self.old.start_worker()
        self.new.start_worker()
        self.srv_old = await asyncio.start_server(
            self.old.handle_connection, "127.0.0.1", 0)
        self.srv_new = await asyncio.start_server(
            self.new.handle_connection, "127.0.0.1", 0)
        port_old = self.srv_old.sockets[0].getsockname()[1]
        port_new = self.srv_new.sockets[0].getsockname()[1]
        self.core = GatewayCore(
            endpoints=[("receiver-old", "127.0.0.1", port_old),
                       ("receiver-new", "127.0.0.1", port_new)],
            staging_cap_bytes=self.cap)
        await self.core.start()
        return self

    async def __aexit__(self, *exc):
        await self.core.close()
        for srv in (self.srv_old, self.srv_new):
            srv.close()
            await srv.wait_closed()


class ResetFlowTests(unittest.IsolatedAsyncioTestCase):

    async def test_reset_pauses_admission_then_restores_and_clears_state(self):
        async with Fixture() as fx:
            # Build some history: one archived package and one whose body is
            # still staged because its receipt stays withheld.
            await fx.old.set_withhold(True)
            done = asyncio.create_task(fx.core.submit("arch", b"a" * KiB))
            inflight = asyncio.create_task(
                fx.core.submit("wing", b"b" * (2 * KiB)))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 3 * KiB))
            self.assertFalse(done.done())
            self.assertFalse(inflight.done())
            # Keep the receipts withheld through the reset (so both uploads
            # truly have no archival conclusion), but make sure the receiver
            # itself is ready to answer again afterwards.
            await fx.old.set_withhold(False)

            # Gate admission during the reset and hammer it with uploads.
            originals = []
            statuses = []

            async def gated_uploads():
                # Start once the reset has paused admission.
                await wait_for(lambda: fx.core.admission_paused)
                for i in range(5):
                    try:
                        await fx.core.submit(f"during-{i}", b"x")
                        statuses.append(200)
                    except RuntimeError:
                        statuses.append(503)
                    await asyncio.sleep(0)

            upload_task = asyncio.create_task(gated_uploads())
            await fx.core.reset()
            stats = fx.core.stats()
            await upload_task

            # Every new upload attempted while resetting was rejected.
            self.assertTrue(statuses, "expected gated upload attempts")
            self.assertEqual(set(statuses), {503})

            # The in-flight package got an honest "unknown", no exception.
            res = await inflight
            self.assertEqual(res["status"], "unknown")
            self.assertIn("reset", res["note"])

            # Post-reset invariants.
            self.assertFalse(fx.core.admission_paused)
            self.assertEqual(len(fx.core.conns), 1)
            self.assertEqual(fx.core.active.endpoint_name, "receiver-old")
            self.assertEqual(fx.core.endpoint_index, 0)
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertEqual(fx.core.peak_bytes, 0)
            self.assertEqual(fx.core.records, {})
            self.assertFalse(fx.core.exhausted)
            self.assertEqual(stats["staging"]["current_bytes"], 0)
            self.assertEqual(stats["staging"]["peak_bytes"], 0)
            self.assertFalse(stats["reset"]["admission_paused"])
            self.assertEqual(stats["active_endpoint"], "receiver-old")

            # Service is back: a fresh upload archives on the old endpoint.
            after = await fx.core.submit("after", b"z" * 100)
            self.assertEqual(after["status"], "archived")
            self.assertEqual(after["endpoint"], "receiver-old")

    async def test_quota_waiting_package_is_cancelled_never_sent(self):
        # Cap fits one 6 KiB body; the second must queue for quota.
        async with Fixture(cap=10 * KiB) as fx:
            await fx.old.set_withhold(True)
            first = asyncio.create_task(
                fx.core.submit("a", b"a" * (6 * KiB)))
            waiter = asyncio.create_task(
                fx.core.submit("b", b"b" * (6 * KiB)))
            self.assertTrue(await wait_for(
                lambda: fx.core.staged_bytes == 6 * KiB))
            await asyncio.sleep(0.2)
            self.assertFalse(waiter.done(), "second package must still wait")

            await fx.core.reset()

            res_first, res_waiter = await asyncio.gather(first, waiter)
            # Neither had a receipt: both unknown, both free their staging.
            self.assertEqual(res_first["status"], "unknown")
            self.assertEqual(res_waiter["status"], "unknown")
            self.assertEqual(res_waiter["note"], "gateway reset")
            self.assertEqual(fx.core.staged_bytes, 0)
            self.assertEqual(fx.core.peak_bytes, 0)
            # The queued package never reached either receiver.
            self.assertNotIn("b", fx.old.archives)
            self.assertNotIn("b", fx.new.archives)

    async def test_overlapping_resets_coalesce_to_one_reconnect(self):
        async with Fixture() as fx:
            # Drive the gateway onto the second endpoint first.
            await fx.old.disconnect_all()
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))

            calls = []
            real_connect = fx.core._connect_current

            async def counting_connect():
                calls.append(1)
                await real_connect()

            fx.core._connect_current = counting_connect
            fx.core.reset_reconnect_delay = 0.3

            # The first reset drives; overlapping requests are refused as
            # busy rather than starting another reconnect.
            first = asyncio.create_task(fx.core.reset())
            await wait_for(lambda: fx.core._reset_in_progress())
            busy = []
            for _ in range(5):
                try:
                    await fx.core.reset()
                except RuntimeError:
                    busy.append(1)
            await first
            self.assertEqual(len(busy), 5)

            # Exactly one reconnect despite six reset requests.
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(fx.core.conns), 1)
            self.assertEqual(fx.core.active.endpoint_name, "receiver-old")
            self.assertFalse(fx.core.admission_paused)

            # A second, later reset works normally and still leaves one
            # connection to the old endpoint.
            await fx.core.reset()
            self.assertEqual(len(calls), 2)
            self.assertEqual(len(fx.core.conns), 1)
            self.assertEqual(fx.core.active.endpoint_name, "receiver-old")

    async def test_failed_reconnect_returns_503_stays_paused_and_retries(self):
        async with Fixture() as fx:
            # A free port with nothing listening.
            srv = await asyncio.start_server(
                lambda r, w: None, "127.0.0.1", 0)
            dead_port = srv.sockets[0].getsockname()[1]
            srv.close()
            await srv.wait_closed()
            fx.core.endpoints[0] = (
                "receiver-old", "127.0.0.1", dead_port)

            with self.assertRaises(OSError):
                await fx.core.reset()

            # The gateway remains paused; uploads are refused, not failed over.
            self.assertTrue(fx.core.admission_paused)
            self.assertIsNone(fx.core.active)
            self.assertEqual(fx.core.conns, [])
            with self.assertRaises(RuntimeError):
                await fx.core.submit("nope", b"n")
            self.assertNotIn("receiver-new",
                             [c.endpoint_name for c in fx.core.conns])

            # Restore the endpoint and retry: service comes back.
            fx.core.endpoints[0] = (
                "receiver-old", "127.0.0.1",
                fx.srv_old.sockets[0].getsockname()[1])
            await fx.core.reset()
            self.assertFalse(fx.core.admission_paused)
            self.assertEqual(len(fx.core.conns), 1)
            self.assertEqual(fx.core.active.endpoint_name, "receiver-old")
            res = await fx.core.submit("recovered", b"r" * 50)
            self.assertEqual(res["status"], "archived")
            self.assertEqual(res["endpoint"], "receiver-old")

    async def test_http_layer_503_during_reset_and_on_failure(self):
        async with Fixture() as fx:
            app = create_app(fx.core)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://gw") as client:
                observed = []

                async def hammer_docs():
                    await wait_for(lambda: fx.core.admission_paused)
                    for _ in range(4):
                        observed.append(
                            (await client.post(
                                "/docs", json={"id": "x", "body": "x"}))
                            .status_code)
                        await asyncio.sleep(0)

                t = asyncio.create_task(hammer_docs())
                resp = await client.post("/gateway/reset")
                await t
                self.assertEqual(resp.status_code, 200)
                self.assertTrue(observed)
                self.assertEqual(set(observed), {503})

                # A normal upload after the reset succeeds.
                ok = await client.post("/docs",
                                       json={"id": "back", "body": "ok"})
                self.assertEqual(ok.status_code, 200)
                self.assertEqual(ok.json()["status"], "archived")

                # Failed reset -> 503 on the reset endpoint itself.
                srv = await asyncio.start_server(
                    lambda r, w: None, "127.0.0.1", 0)
                dead_port = srv.sockets[0].getsockname()[1]
                srv.close()
                await srv.wait_closed()
                fx.core.endpoints[0] = (
                    "receiver-old", "127.0.0.1", dead_port)
                bad = await client.post("/gateway/reset")
                self.assertEqual(bad.status_code, 503)
                docs = await client.post(
                    "/docs", json={"id": "still", "body": "no"})
                self.assertEqual(docs.status_code, 503)

                fx.core.endpoints[0] = (
                    "receiver-old", "127.0.0.1",
                    fx.srv_old.sockets[0].getsockname()[1])
                again = await client.post("/gateway/reset")
                self.assertEqual(again.status_code, 200)

    async def test_no_standby_traffic_during_reset(self):
        # Regression for the original bug: once a reset starts, uploads must
        # be refused and nothing may be sent toward the standby endpoint.
        async with Fixture() as fx:
            # Drive the gateway onto the second endpoint first.
            await fx.old.disconnect_all()
            self.assertTrue(await wait_for(
                lambda: fx.core.active is not None
                and fx.core.active.endpoint_name == "receiver-new"))
            warm = await fx.core.submit("on-new", b"m")
            self.assertEqual(warm["endpoint"], "receiver-new")
            before = {k: v["count"] for k, v in fx.new.archives.items()}

            rejected = []
            accepted_unknown = []

            async def attempt(i):
                try:
                    res = await fx.core.submit(f"race-{i}", b"r")
                    accepted_unknown.append(res["status"])
                except RuntimeError:
                    rejected.append(i)

            # Hold the reconnect inside the reset so admission is paused for
            # a controllable window while we race uploads against it.
            gate = asyncio.Event()
            real_connect = fx.core._connect_current

            async def slow_connect():
                await gate.wait()
                await real_connect()

            fx.core._connect_current = slow_connect
            reset_task = asyncio.create_task(fx.core.reset())
            self.assertTrue(await wait_for(lambda: fx.core.admission_paused))
            racers = [asyncio.create_task(attempt(i)) for i in range(8)]
            await asyncio.sleep(0.2)
            gate.set()
            await asyncio.gather(*racers, reset_task)

            # Every racer was rejected with 503; none went out at all.
            self.assertEqual(len(rejected), 8)
            self.assertEqual(accepted_unknown, [])
            self.assertEqual(
                {k: v["count"] for k, v in fx.new.archives.items()}, before)
            self.assertEqual(len(fx.core.conns), 1)
            self.assertEqual(fx.core.active.endpoint_name, "receiver-old")


    async def test_overlapping_http_resets_return_200_or_busy_503_once(self):
        async with Fixture() as fx:
            fx.core.reset_reconnect_delay = 0.3
            app = create_app(fx.core)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                    transport=transport, base_url="http://gw") as client:
                resps = await asyncio.gather(*[
                    client.post("/gateway/reset") for _ in range(5)])
                codes = sorted(r.status_code for r in resps)
                # Exactly one reset actually ran; the rest hit the busy 503.
                self.assertEqual(codes.count(200), 1, codes)
                self.assertEqual(codes.count(503), 4, codes)
                # Still only one reconnect, one connection, on the old end.
                self.assertEqual(len(fx.core.conns), 1)
                self.assertEqual(fx.core.active.endpoint_name,
                                 "receiver-old")


if __name__ == "__main__":
    unittest.main()
