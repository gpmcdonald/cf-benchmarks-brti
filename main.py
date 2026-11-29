"""Local FastAPI sidecar. No external calls without credentials."""
import asyncio
import os
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from time import time_ns
from typing import Literal

import httpx
from fastapi import FastAPI, HTTPException, Query
from websockets.exceptions import InvalidStatus, WebSocketException

from cf_brti import CFBenchmarks, ProviderResponseError, REST, iter_ticks


def build_app(*, transport=None, settings=None):
    env = os.environ if settings is None else settings

    @asynccontextmanager
    async def lifespan(app):
        name, key = env.get("CFB_USERNAME"), env.get("CFB_API_KEY")
        app.state.tick = None
        app.state.feed_status = "disabled"
        app.state.client = None
        if not (name and key):
            yield
            return
        async with httpx.AsyncClient(base_url=REST, auth=(name, key), timeout=10,
                                     transport=transport, headers={"Accept": "application/json"}) as http:
            app.state.client = CFBenchmarks(http)
            task = None
            if env.get("CFB_ENABLE_STREAM") == "1":
                app.state.feed_status = "waiting"
                task = asyncio.create_task(stream_worker(app, name, key))
            try:
                yield
            finally:
                if task:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

    app = FastAPI(title="CF Benchmarks BRTI | Read-only", lifespan=lifespan)

    async def pull(operation, *args):
        client = app.state.client
        if client is None:
            raise HTTPException(503, "Set CFB_USERNAME and CFB_API_KEY on the server")
        try:
            return await getattr(client, operation)(*args)
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            detail = {401: "CF Benchmarks rejected the credentials",
                      403: "Check CF Benchmarks dataset entitlement", 429: "CF Benchmarks rate limit reached"}.get(code, "CF Benchmarks request failed")
            raise HTTPException(503 if code == 429 else 502, detail) from None
        except (httpx.HTTPError, ValueError, TypeError, KeyError, ProviderResponseError):
            raise HTTPException(502, "CF Benchmarks returned an unavailable or invalid result") from None

    @app.get("/health")
    async def health():
        return {"rest_configured": app.state.client is not None,
                "stream_status": app.state.feed_status}

    @app.get("/brti/latest")
    async def latest():
        return await pull("latest")

    @app.get("/brti/recent")
    async def recent():
        return await pull("recent")

    @app.get("/brti/history")
    async def history(start: datetime, timespan: Literal["HOUR", "DAY"] = "HOUR"):
        if start.tzinfo is None:
            raise HTTPException(422, "Include Z or an explicit UTC offset")
        from datetime import timezone
        utc = start.astimezone(timezone.utc)
        if utc.minute or utc.second or utc.microsecond or (timespan == "DAY" and utc.hour):
            raise HTTPException(422, "Align start to a UTC hour or UTC midnight")
        return await pull("history", start, timespan)

    @app.get("/cfb/curves")
    async def curves(curve_id: str = Query(min_length=1, max_length=100)):
        return await pull("curves", curve_id)

    @app.get("/brti/live")
    async def live():
        tick = app.state.tick
        if tick is None:
            raise HTTPException(503, "No live tick received")
        now = time_ns() // 1_000_000
        age = now - tick["time"]
        fresh = (app.state.feed_status == "receiving" and -1000 <= age <= 3000
                 and 0 <= now - tick["received_ms"] <= 3000
                 and not tick.get("repeatOfPreviousValue"))
        return {"source": "CF Benchmarks", "fresh": bool(fresh), "age_ms": age, "tick": tick}

    return app


async def stream_worker(app, name, key):
    delay = 1
    while True:
        try:
            async with asyncio.timeout(15) as window:
                async for tick in iter_ticks(name, key):
                    window.reschedule(asyncio.get_running_loop().time() + 15)
                    delay = 1
                    old = app.state.tick
                    if old is None or (tick["time"], tick.get("amendTime", 0) or 0) > (
                            old["time"], old.get("amendTime", 0) or 0):
                        app.state.tick = tick
                    app.state.feed_status = "receiving"
        except ProviderResponseError:
            app.state.feed_status = "subscription_rejected"
            return
        except InvalidStatus as exc:
            if exc.response.status_code in (401, 403):
                app.state.feed_status = "auth_rejected"
                return
        except (OSError, TimeoutError, WebSocketException, ValueError, AttributeError):
            pass
        app.state.feed_status = "reconnecting"
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)


app = build_app()
