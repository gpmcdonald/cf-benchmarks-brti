import asyncio
import json
import unittest
from contextlib import asynccontextmanager

import httpx
from fastapi.testclient import TestClient
from catalog import CATALOG
from cf_brti import iter_ticks
from main import build_app


class MultiIndexTests(unittest.TestCase):
    def test_all_catalog_and_batches(self):
        calls = []
        def upstream(req):
            ids = req.url.params["id"].split(",")
            calls.append(ids)
            return httpx.Response(200, json={"payload": {"latest_values": {
                i: {"value": "1.2", "time": 123} for i in ids}}})
        with TestClient(build_app(transport=httpx.MockTransport(upstream),
                                  settings={"CFB_USERNAME": "u", "CFB_API_KEY": "k"})) as c:
            self.assertEqual(c.get("/cfb/products").json()["count"], 103)
            output = c.get("/cfb/latest?ids=ALL").json()
            self.assertEqual(set(output["values"]), set(CATALOG))
            self.assertEqual(output["missing"], [])
            self.assertEqual([len(x) for x in calls], [30, 30, 30, 13])
            self.assertEqual(c.get("/cfb/index/BOGUS/live").status_code, 404)
            self.assertEqual(c.get("/cfb/index/BRR/live").status_code, 422)

    def test_daily_reference_rate(self):
        def upstream(req):
            self.assertEqual(req.url.params["id"], "ETHBTC_USDRR")
            self.assertNotIn("maxResolution", req.url.params)
            if "history" in req.url.path:
                self.assertEqual(req.url.params["timespan"], "MONTH")
                self.assertEqual(req.url.params["timestamp"], "2026-11-01T00:00:00Z")
            return httpx.Response(200, json={"payload": [{"value": "0.028", "time": 123}]})
        with TestClient(build_app(transport=httpx.MockTransport(upstream),
                                  settings={"CFB_USERNAME": "u", "CFB_API_KEY": "k"})) as c:
            self.assertEqual(c.get("/cfb/index/ETHBTC_USDRR/recent").status_code, 200)
            self.assertEqual(c.get("/cfb/index/ETHBTC_USDRR/history?start=2026-11-01T00:00:00Z").status_code, 200)
            self.assertEqual(c.get("/cfb/index/ETHBTC_USDRR/history?start=2026-11-01T00:00:00Z&timespan=HOUR").status_code, 422)

    def test_mixed_entitlements(self):
        class Socket:
            sent = []
            async def send(self, message):
                self.sent.append(json.loads(message))
            async def recv(self):
                return json.dumps({"type": "info", "streams": [
                    {"id": "ETHUSD_RTI", "maxResolution": "PER_SECOND"},
                    {"id": "BRTI", "maxResolution": "PER_200MS"}]})
            async def __aiter__(self):
                for i in ("ETHUSD_RTI", "BRTI", "SOLUSD_RTI"):
                    yield json.dumps({"type": "value", "id": i, "value": "15", "time": 123})
        ws = Socket()

        @asynccontextmanager
        async def socket(*args, **kwargs):
            yield ws

        state = {}

        async def check():
            data = [tick["id"] async for tick in iter_ticks("u", "k", socket=socket,
                    ids=("ETHUSD_RTI", "BRTI", "SOLUSD_RTI"), state=state)]
            self.assertEqual(data, ["ETHUSD_RTI", "BRTI"])
        asyncio.run(check())
        self.assertEqual(ws.sent[0], {"type": "info"})
        self.assertEqual([x["maxResolution"] for x in ws.sent[1:]], ["PER_SECOND", "PER_200MS"])
        self.assertEqual(state["SOLUSD_RTI"], "not_entitled")
