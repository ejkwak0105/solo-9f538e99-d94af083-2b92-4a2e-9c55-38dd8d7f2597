"""Gateway HTTP API.

  POST /docs                upload one package: {"id": ..., "body": ...}
                            (body <= 8 KiB; set "body_base64": true for
                            binary). Responds when the archive result is
                            known: archived (with endpoint + receipt) or
                            unknown. 413 if the single package is too big.
                            503 while a reset is in progress (or after a
                            failed reset until the next one succeeds).
  GET  /gateway/stats       staging current/peak/cap, connections, packages,
                            reset state (in_progress/broken/admission_paused)
  POST /gateway/reset       start the next drill round. Pauses admission at
                            once, resolves every undecided upload as unknown
                            (quota-waiters are cancelled, never sent), drops
                            all connections, clears the ledger and zeroes
                            staging current/peak, then makes exactly one
                            reconnect to the first endpoint. 200 on success;
                            503 if the reconnect fails (retry) or if a reset
                            is already running (only one reconnect is made).
  GET  /gateway/overview    gateway stats + both receivers' archive stats

Run:  python -m gateway.app
Env:  ENDPOINTS=receiver-old@host:9001,receiver-new@host:9002
      CONTROL_URLS=receiver-old=http://host:19001,...
      STAGING_CAP_BYTES=65536  MAX_DOC_BYTES=8192  PORT=8000
      RESET_RECONNECT_DELAY_S=<optional test seam, unset in production>
"""

from __future__ import annotations

import base64
import binascii
import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .core import GatewayCore

log = logging.getLogger("gateway.app")

MAX_DOC_BYTES = int(os.environ.get("MAX_DOC_BYTES", str(8 * 1024)))


class DocIn(BaseModel):
    id: str = Field(min_length=1, max_length=256)
    body: str = ""
    body_base64: bool = False


def parse_endpoints() -> list[tuple[str, str, int]]:
    raw = os.environ.get(
        "ENDPOINTS",
        "receiver-old@127.0.0.1:9001,receiver-new@127.0.0.1:9002")
    endpoints = []
    for item in raw.split(","):
        name, addr = item.strip().split("@", 1)
        host, port = addr.rsplit(":", 1)
        endpoints.append((name.strip(), host.strip(), int(port)))
    return endpoints


def parse_control_urls() -> dict[str, str]:
    raw = os.environ.get(
        "CONTROL_URLS",
        "receiver-old=http://127.0.0.1:19001,receiver-new=http://127.0.0.1:19002")
    urls = {}
    for item in raw.split(","):
        name, url = item.strip().split("=", 1)
        urls[name.strip()] = url.strip().rstrip("/")
    return urls


def create_app(core: GatewayCore | None = None) -> FastAPI:
    if core is None:
        core = GatewayCore(
            endpoints=parse_endpoints(),
            staging_cap_bytes=int(os.environ.get("STAGING_CAP_BYTES", "65536")))
        delay = os.environ.get("RESET_RECONNECT_DELAY_S")
        if delay:
            # Test/observability seam: hold the paused window this long
            # before the reset reconnects. Unset in normal operation.
            core.reset_reconnect_delay = float(delay)
    control_urls = parse_control_urls()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await core.start()
        yield
        await core.close()

    app = FastAPI(title="archive-gateway", docs_url=None, redoc_url=None,
                  lifespan=lifespan)

    @app.post("/docs", status_code=200)
    async def post_doc(doc: DocIn):
        if doc.body_base64:
            try:
                body = base64.b64decode(doc.body, validate=True)
            except (binascii.Error, ValueError):
                raise HTTPException(422, "body is not valid base64")
        else:
            body = doc.body.encode("utf-8")
        if len(body) > MAX_DOC_BYTES:
            raise HTTPException(
                413, f"package body {len(body)} bytes exceeds "
                     f"{MAX_DOC_BYTES} byte limit")
        if len(body) > core.cap:
            raise HTTPException(
                413, f"package body {len(body)} bytes can never fit the "
                     f"{core.cap} byte staging budget")
        try:
            return await core.submit(doc.id, body)
        except RuntimeError as exc:
            raise HTTPException(503, str(exc))

    @app.get("/gateway/stats")
    async def gateway_stats():
        return core.stats()

    @app.post("/gateway/reset")
    async def gateway_reset():
        try:
            await core.reset()
        except Exception as exc:
            # Either a reset is already running (overlapping call), or the
            # reconnect failed. In both cases admission stays paused and the
            # operator may call reset again; only one reconnect is ever made.
            raise HTTPException(503, str(exc))
        return core.stats()

    @app.get("/gateway/overview")
    async def gateway_overview():
        receivers = {}
        async with httpx.AsyncClient(timeout=5.0) as client:
            for name, url in control_urls.items():
                try:
                    resp = await client.get(f"{url}/stats")
                    receivers[name] = resp.json()
                except httpx.HTTPError as exc:
                    receivers[name] = {"error": str(exc)}
        return {"gateway": core.stats(), "receivers": receivers}

    return app


app = create_app()


def main():
    import uvicorn

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(name)s %(message)s")
    uvicorn.run(app, host=os.environ.get("HOST", "0.0.0.0"),
                port=int(os.environ.get("PORT", "8000")),
                log_level="info")


if __name__ == "__main__":
    main()
