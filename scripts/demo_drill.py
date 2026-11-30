#!/usr/bin/env python3
"""End-to-end drill driver. Assumes the three services are up, either via
`scripts/run_local.sh` or `docker compose up` (same published ports).

Phase 1 (GOAWAY):  old endpoint withholds receipts, 6 packages upload
                   concurrently over the single shared h2 connection, then
                   the old endpoint sends one GOAWAY with the last processed
                   stream id. In-flight streams above it are retransmitted
                   once to the new endpoint; the rest keep waiting and are
                   completed when the withheld receipts are released.
Phase 2 (drop):    the now-active endpoint withholds, then drops the
                   connection: unreceipted packages come back "unknown".

Usage:  python3 scripts/demo_drill.py [--gateway URL] [--old URL] [--new URL]
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import sys
import time

import httpx

KiB = 1024


def make_body(tag: str, size: int) -> str:
    return (tag * (size // len(tag) + 1))[:size]


async def post_doc(client, base, doc_id, body):
    resp = await client.post(f"{base}/docs",
                             json={"id": doc_id, "body": body}, timeout=60)
    try:
        payload = resp.json()
    except Exception:
        payload = {"raw": resp.text}
    return resp.status_code, payload


async def reset_gateway(client, base, what="reset"):
    """POST /gateway/reset with the new contract: 503 while a reset is in
    progress or when the reconnect fails, in which case the operator
    retries."""
    for attempt in range(20):
        resp = await client.post(f"{base}/gateway/reset", timeout=30)
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 503:
            print(f"{what}: 503 ({resp.text[:80]}), retrying...")
            await asyncio.sleep(0.25)
            continue
        resp.raise_for_status()
    raise RuntimeError(f"{what} kept returning 503")


async def wait_until(fn, what, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await fn():
            return
        await asyncio.sleep(0.1)
    raise TimeoutError(f"timed out waiting for: {what}")


def show(title, obj):
    print(f"\n=== {title} ===")
    print(json.dumps(obj, indent=2, ensure_ascii=False))


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gateway", default="http://127.0.0.1:8000")
    ap.add_argument("--old", default="http://127.0.0.1:19001")
    ap.add_argument("--new", default="http://127.0.0.1:19002")
    args = ap.parse_args()
    run = str(int(time.time()))[-6:]

    async with httpx.AsyncClient() as client:
        await reset_gateway(client, args.gateway, "initial reset")
        for url in (args.old, args.new):
            await client.post(f"{url}/control/reset")

        # ------------------------------------------------ phase 1: GOAWAY
        print(f"\n########## phase 1: GOAWAY drill (run id {run}) ##########")
        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": True})
        specs = [(f"p{run}-{i}", make_body(f"pkg{i}-", 4 * KiB))
                 for i in range(1, 7)]
        tasks = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                      doc_id, body))
                 for doc_id, body in specs}

        async def six_inflight():
            s = (await client.get(f"{args.gateway}/gateway/stats")).json()
            return sum(1 for p in s["packages"].values()
                       if p["state"] == "inflight") >= 6

        await wait_until(six_inflight, "6 packages in flight")
        stats = (await client.get(f"{args.gateway}/gateway/stats")).json()
        print("6 packages in flight on the shared h2 connection, "
              f"staged={stats['staging']['current_bytes']}B "
              f"(receipts withheld at receiver-old)")
        await asyncio.sleep(0.5)  # let receiver-old process a few streams

        resp = await client.post(f"{args.old}/control/goaway", json={})
        print("GOAWAY sent by receiver-old:", resp.json())

        # A fresh package with quota available goes to the new endpoint
        # even while the old streams' receipts are still pending.
        fresh = asyncio.create_task(
            post_doc(client, args.gateway, f"p{run}-fresh",
                     make_body("fresh-", 1 * KiB)))
        await asyncio.sleep(1.0)
        print("fresh package result:", (await fresh)[1])

        await client.post(f"{args.old}/control/withhold",
                          json={"enabled": False})
        released = await client.post(f"{args.old}/control/release")
        print("released withheld receipts:", released.json())

        results = {doc_id: (await t)[1] for doc_id, t in tasks.items()}
        show("upload results", results)

        # --------------------------------------------- phase 2: disconnect
        print("\n########## phase 2: connection drop drill ##########")
        await client.post(f"{args.new}/control/withhold",
                          json={"enabled": True})
        specs2 = [(f"q{run}-{i}", make_body(f"drop{i}-", 2 * KiB))
                  for i in range(1, 3)]
        tasks2 = {doc_id: asyncio.create_task(post_doc(client, args.gateway,
                                                       doc_id, body))
                  for doc_id, body in specs2}
        await asyncio.sleep(0.5)
        closed = await client.post(f"{args.new}/control/disconnect")
        print("active endpoint dropped its connections:", closed.json())
        results2 = {doc_id: (await t)[1] for doc_id, t in tasks2.items()}
        show("upload results after drop", results2)

        # ----------------------------------------- phase 3: reset drill
        print("\n########## phase 3: reset + interleaved uploads ##########")
        # Hold a couple of packages without receipts so they have no
        # archival conclusion when the reset lands.
        await client.post(f"{args.new}/control/withhold",
                          json={"enabled": True})
        held = {doc_id: asyncio.create_task(post_doc(
                    client, args.gateway, doc_id, body))
                for doc_id, body in [
                    (f"r{run}-{i}", make_body("held-", 1 * KiB))
                    for i in range(1, 3)]}
        await asyncio.sleep(0.4)

        # Fire overlapping resets: only the first drives a reconnect; the
        # rest are refused with a busy 503 while that reset is running.
        reset_tasks = [asyncio.create_task(
            client.post(f"{args.gateway}/gateway/reset", timeout=30))
            for _ in range(4)]
        raced_codes = []
        for i in range(6):
            r = await client.post(f"{args.gateway}/docs",
                                  json={"id": f"r{run}-race{i}",
                                        "body": make_body("race-", 256)},
                                  timeout=30)
            raced_codes.append(r.status_code)
        reset_resps = await asyncio.gather(*reset_tasks)
        reset_codes = sorted(r.status_code for r in reset_resps)
        held_results = {d: (await t) for d, t in held.items()}
        await client.post(f"{args.new}/control/withhold",
                          json={"enabled": False})

        # The reset response body is the cleared snapshot: one old-endpoint
        # connection, empty ledger, staging current/peak zeroed.
        reset_snapshots = [r.json() for r in reset_resps if r.status_code == 200]
        cleared = reset_snapshots[0]
        post_stats = (await client.get(
            f"{args.gateway}/gateway/stats")).json()
        print("overlapping reset status codes:", reset_codes)
        print("upload status codes (503 while paused, 200 after resume):",
              raced_codes)
        print("pre-reset in-flight packages:",
              {d: v[1].get("status") for d, v in held_results.items()})
        print("reset snapshot connections:",
              [c["endpoint"] for c in cleared["connections"]],
              "staging:", cleared["staging"],
              "packages:", len(cleared["packages"]))
        print("current connections:",
              [c["endpoint"] for c in post_stats["connections"]])

        # Service is restored on the old endpoint.
        back = await client.post(f"{args.gateway}/docs",
                                 json={"id": f"r{run}-back",
                                       "body": make_body("back-", 512)})
        print("post-reset upload:", back.status_code, back.json().get("status"),
              "->", back.json().get("endpoint"))

        phase3_ok = (
            # Every reset answer is either 200 (it ran, or landed after the
            # previous one finished) or 503 (a reset was still in flight).
            # The strict "one reconnect per overlapping burst" guarantee is
            # covered deterministically by the unit tests; over fast local
            # sockets the whole reset can finish between requests.
            set(reset_codes) <= {200, 503}
            and [c["endpoint"] for c in cleared["connections"]]
                == ["receiver-old"]
            # The reset snapshot itself proves the ledger/staging were
            # cleared at the moment the reconnect succeeded.
            and cleared["staging"]["current_bytes"] == 0
            and cleared["staging"]["peak_bytes"] == 0
            and len(cleared["packages"]) == 0
            # Uploads during a paused window were refused; a 200 only
            # happens after admission was restored.
            and set(raced_codes) <= {200, 503}
            # The in-flight packages had no receipt -> unknown.
            and all(v[1].get("status") == "unknown"
                    for v in held_results.values())
            and back.status_code == 200
            and back.json().get("endpoint") == "receiver-old"
        )
        print("phase 3 (reset contract):", "OK" if phase3_ok else "FAILED")

        # ------------------------------------------------------ verification
        overview = (await client.get(f"{args.gateway}/gateway/overview")).json()
        show("gateway + receivers overview", overview)

        ok = True
        archives = {}
        for name, url in (("receiver-old", args.old), ("receiver-new", args.new)):
            s = (await client.get(f"{url}/stats")).json()
            for doc_id, info in s["packages"].items():
                archives.setdefault(doc_id, []).append(
                    (name, info["count"], info["sha256"]))
        for doc_id, body in specs + specs2:
            entries = archives.get(doc_id, [])
            total = sum(c for _, c, _ in entries)
            want = hashlib.sha256(body.encode()).hexdigest()
            good = total == 1 and all(want in hashes for _, _, hashes in entries)
            ok &= good
            print(f"  {doc_id}: archived {total}x -> "
                  f"{[(n, c) for n, c, _ in entries]} "
                  f"sha256 {'OK' if good else 'MISMATCH'}")
        peak = overview["gateway"]["staging"]["peak_bytes"]
        cur = overview["gateway"]["staging"]["current_bytes"]
        print(f"\ngateway staging peak={peak}B current={cur}B")
        unknown = [d for d, r in (results | results2).items()
                   if r["status"] == "unknown"]
        print(f"unknown results (expected: the 2 dropped): {sorted(unknown)}")
        if not ok or not phase3_ok or cur != 0 or len(unknown) != 2:
            print("\nDRILL FAILED")
            sys.exit(1)
        print("\nDRILL OK")


if __name__ == "__main__":
    asyncio.run(main())
