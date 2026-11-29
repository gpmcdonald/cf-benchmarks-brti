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

from catalog import CATALOG, select_ids
from cf_brti import CFBenchmarks, INDEX, ProviderResponseError, REST, history_period, iter_ticks


def build_app(*, transport=None, settings=None):
    env = os.environ if settings is None else settings

    @asynccontextmanager
    async def lifespan(app):
        name, key = env.get("CFB_USERNAME"), env.get("CFB_API_KEY")
        app.state.ticks = {}
        app.state.streams = {}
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
                try:
                    selection = tuple(i for i in select_ids(env.get("CFB_STREAM_IDS", INDEX))
                                      if CATALOG[i]["kind"] == "rti")
                    if not selection:
                        raise ValueError("No RTIs selected")
                except ValueError:
                    app.state.feed_status = "invalid_stream_selection"
                else:
                    app.state.streams.update(dict.fromkeys(selection, "waiting"))
                    app.state.feed_status = "waiting"
                    task = asyncio.create_task(stream_worker(app, name, key, selection))
            try:
                yield
            finally:
                if task:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

    app = FastAPI(title="CME CF Benchmarks | Read-only", lifespan=lifespan)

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

    def known(index_id):
        i = index_id.strip().upper()
        if i not in CATALOG:
            raise HTTPException(404, "Index not in /cfb/products")
        return i

    @app.get("/cfb/products")
    async def products():
        return {"count": len(CATALOG), "products": list(CATALOG.values())}

    @app.get("/cfb/latest")
    async def latest_all(ids: str = "BRTI"):
        try:
            selected = select_ids(ids)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        values = {}
        failed = []
        for offset in range(0, len(selected), 30):
            batch = selected[offset:offset + 30]
            try:
                values.update(await pull("latest_batch", batch))
            except HTTPException as exc:
                if exc.status_code != 502 or exc.detail != "Check CF Benchmarks dataset entitlement":
                    raise
                failed.extend(batch)
        return {"values": {i: values[i] for i in selected if i in values},
                "missing": [i for i in selected if i not in values],
                "entitlement_failed_batches": failed}

    @app.get("/cfb/index/{index_id}/latest")
    async def latest_index(index_id: str):
        return await pull("latest", known(index_id))

    @app.get("/cfb/index/{index_id}/recent")
    async def recent_index(index_id: str):
        return await pull("recent", known(index_id))

    @app.get("/cfb/index/{index_id}/history")
    async def history_index(index_id: str, start: datetime,
                            timespan: Literal["HOUR", "DAY", "MONTH", "YEAR"] | None = None):
        i = known(index_id)
        try:
            start, timespan = history_period(start, timespan, i)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        return await pull("history", start, timespan, i)

    @app.get("/cfb/stream-status")
    async def stream_status():
        return {"status": app.state.feed_status, "streams": app.state.streams}

    def live_snapshot(i):
        if CATALOG[i]["kind"] != "rti":
            raise HTTPException(422, "Reference rates are daily; use the latest or history route")
        state = app.state.streams.get(i, "not_selected")
        tick = app.state.ticks.get(i)
        if tick is None:
            message = "No live tick received" if i == INDEX else f"No live tick received ({state})"
            raise HTTPException(503, message)
        now = time_ns() // 1_000_000
        age = now - tick["time"]
        fresh = (app.state.feed_status == "receiving" and state == "receiving" and -1000 <= age <= 3000
                 and 0 <= now - tick["received_ms"] <= 3000
                 and not tick.get("repeatOfPreviousValue"))
        return {"source": "CF Benchmarks", "fresh": bool(fresh), "age_ms": age, "tick": tick}

    @app.get("/brti/live")
    async def live():
        return live_snapshot(INDEX)

    @app.get("/cfb/index/{index_id}/live")
    async def live_index(index_id: str):
        return live_snapshot(known(index_id))

    return app


async def stream_worker(app, name, key, ids):
    delay = 1
    while True:
        try:
            async with asyncio.timeout(15) as window:
                async for tick in iter_ticks(name, key, ids=ids, state=app.state.streams):
                    window.reschedule(asyncio.get_running_loop().time() + 15)
                    delay = 1
                    index = tick["id"]
                    old = app.state.ticks.get(index)
                    if old is None or (tick["time"], tick.get("amendTime", 0) or 0) > (
                            old["time"], old.get("amendTime", 0) or 0):
                        app.state.ticks[index] = tick
                    app.state.streams[index] = "receiving"
                    app.state.feed_status = "receiving"
        except ProviderResponseError:
            app.state.feed_status = "subscription_rejected"
            return
        except InvalidStatus as exc:
            if exc.response.status_code in (401, 403):
                app.state.feed_status = "auth_rejected"
                return
        except (OSError, TimeoutError, WebSocketException, ValueError, AttributeError, KeyError, TypeError):
            pass
        app.state.feed_status = "reconnecting"
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)


app = build_app()
