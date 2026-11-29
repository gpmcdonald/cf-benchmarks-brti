"""Read-only CF Benchmarks client. Credentials are supplied by the caller."""
import json
from base64 import b64encode
from decimal import Decimal, InvalidOperation
from time import time_ns
from datetime import datetime, timezone

import httpx
from websockets.asyncio.client import connect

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

    async def latest(self):
        result = await self._get("latest_values", id=INDEX, maxResolution=RESOLUTION)
        return result["latest_values"][INDEX]

    async def recent(self):
        return await self._get("values", id=INDEX, maxResolution=RESOLUTION)

    async def history(self, start: datetime, timespan: str):
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("Provide an explicit UTC offset")
        start = start.astimezone(timezone.utc)
        if timespan not in ("HOUR", "DAY") or start.minute or start.second or start.microsecond or (timespan == "DAY" and start.hour):
            raise ValueError("Use a UTC hour boundary for HOUR or UTC midnight for DAY")
        return await self._get("history/values", id=INDEX, timespan=timespan,
                               timestamp=start.isoformat().replace("+00:00", "Z"))

    async def curves(self, curve_id: str):
        return await self._get("curves", id=curve_id)


async def iter_ticks(username, key, *, socket=connect):
    basic = b64encode(f"{username}:{key}".encode()).decode("ascii")
    async with socket(WS, additional_headers={"Authorization": "Basic " + basic}) as ws:
        await ws.send(json.dumps({"type": "subscribe", "id": INDEX, "stream": "value",
                                  "maxResolution": RESOLUTION}))
        async for raw in ws:
            received = time_ns() // 1_000_000
            item = json.loads(raw)
            if item.get("type") == "subscribe" and item.get("success") is False:
                raise ProviderResponseError("Subscription rejected; check BRTI entitlement")
            if item.get("type") != "value" or item.get("id") != INDEX:
                continue
            try:
                price = Decimal(item["value"])
                source_time = item["time"]
                if type(source_time) is not int or source_time <= 0 or not price.is_finite() or price <= 0:
                    continue
            except (KeyError, TypeError, InvalidOperation):
                continue
            yield {**item, "value": str(price), "received_ms": received}
