"""Read-only CF Benchmarks client. Credentials are supplied by the caller."""
import json
from base64 import b64encode
from decimal import Decimal, InvalidOperation
from time import time_ns
from datetime import datetime, timezone

import httpx
from websockets.asyncio.client import connect

from catalog import CATALOG

REST = "https://www.cfbenchmarks.com/api/v1/"
WS = "wss://www.cfbenchmarks.com/ws/v4"
INDEX = "BRTI"
RESOLUTION = "PER_200MS"


class ProviderResponseError(Exception):
    pass


class CFBenchmarks:
    def __init__(self, http: httpx.AsyncClient):
        self.http = http

    async def _get(self, route, **params):
        response = await self.http.get(route, params=params)
        response.raise_for_status()
        body = response.json()
        if not isinstance(body, dict) or body.get("error") or body.get("payload") is None:
            raise ProviderResponseError("Provider did not return a data payload")
        return body["payload"]

    async def latest(self, index=INDEX):
        result = await self.latest_batch((index,))
        return result[index]

    async def latest_batch(self, ids):
        ids = tuple(ids)
        if not 1 <= len(ids) <= 30:
            raise ValueError("Latest values accepts 1–30 IDs per request")
        params = {"id": ",".join(ids)}
        if any(CATALOG[i]["kind"] == "rti" for i in ids):
            params["maxResolution"] = RESOLUTION
        result = await self._get("latest_values", **params)
        return result["latest_values"]

    async def recent(self, index=INDEX):
        params = {"id": index}
        if CATALOG[index]["kind"] == "rti":
            params["maxResolution"] = RESOLUTION
        return await self._get("values", **params)

    async def history(self, start: datetime, timespan: str, index=INDEX):
        start, timespan = history_period(start, timespan, index)
        return await self._get("history/values", id=index, timespan=timespan,
                               timestamp=start.isoformat().replace("+00:00", "Z"))

    async def curves(self, curve_id: str):
        return await self._get("curves", id=curve_id)


def history_period(start, timespan, index):
    if start.tzinfo is None or start.utcoffset() is None:
        raise ValueError("Provide an explicit UTC offset")
    start = start.astimezone(timezone.utc)
    rti = CATALOG[index]["kind"] == "rti"
    timespan = timespan or ("HOUR" if rti else "MONTH")
    if timespan not in (("HOUR", "DAY") if rti else ("MONTH", "YEAR")):
        raise ValueError("Use HOUR/DAY for RTI or MONTH/YEAR for reference rates")
    unaligned = start.minute or start.second or start.microsecond
    unaligned |= bool(timespan != "HOUR" and start.hour)
    unaligned |= bool(timespan in ("MONTH", "YEAR") and start.day != 1)
    unaligned |= bool(timespan == "YEAR" and start.month != 1)
    if unaligned:
        raise ValueError("Align the start to the selected UTC period boundary")
    return start, timespan


async def iter_ticks(username, key, *, socket=connect, ids=(INDEX,), state=None):
    basic = b64encode(f"{username}:{key}".encode()).decode("ascii")
    async with socket(WS, additional_headers={"Authorization": "Basic " + basic}) as ws:
        if state is not None:
            await ws.send(json.dumps({"type": "info"}))
            info = json.loads(await ws.recv())
            if info.get("type") != "info" or not isinstance(info.get("streams"), list):
                raise ProviderResponseError("Unable to confirm WebSocket entitlements")
            available = {entry["id"]: entry.get("maxResolution") for entry in info["streams"]}
            state.update({i: "waiting" if i in available else "not_entitled" for i in ids})
            ids = tuple(i for i in ids if i in available)
        if not ids:
            raise ProviderResponseError("No requested streams available for this key")
        active = set(ids)
        for i in ids:
            resolution = RESOLUTION if state is None or available[i] == RESOLUTION else "PER_SECOND"
            await ws.send(json.dumps({"type": "subscribe", "id": i, "stream": "value",
                                      "maxResolution": resolution}))
        async for raw in ws:
            received = time_ns() // 1_000_000
            item = json.loads(raw)
            if item.get("type") == "subscribe" and item.get("success") is False:
                denied = item.get("id") or (ids[0] if len(ids) == 1 else None)
                if state is None or denied not in active:
                    raise ProviderResponseError("Subscription rejected; check entitlement")
                state[denied] = "subscription_rejected"
                active.discard(denied)
                if not active:
                    raise ProviderResponseError("All subscriptions were rejected")
                continue
            if item.get("type") != "value" or item.get("id") not in active:
                continue
            try:
                price = Decimal(item["value"])
                source_time = item["time"]
                if type(source_time) is not int or source_time <= 0 or not price.is_finite() or price <= 0:
                    continue
            except (KeyError, TypeError, InvalidOperation):
                continue
            yield {**item, "value": str(price), "received_ms": received}
