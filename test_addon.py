import asyncio
import json
import unittest
from contextlib import asynccontextmanager

import httpx
from fastapi.testclient import TestClient
from cf_brti import iter_ticks, ProviderResponseError
from main import build_app


class AddOnTests(unittest.TestCase):
    def test_all_pulls(self):
        seen = []
        def handler(req):
            self.assertEqual(req.headers["Authorization"], "Basic dTpr")
            route = req.url.path
            seen.append(route)
            if "curves" in route:
                self.assertEqual(req.url.params["id"], "TEST_CURVE")
            else:
                self.assertEqual(req.url.params["id"], "BRTI")
            if route.endswith("history/values"):
                self.assertEqual(req.url.params["timestamp"], "2026-11-29T12:00:00Z")
                self.assertEqual(req.url.params["timespan"], "HOUR")
            elif "curves" not in route:
                self.assertEqual(req.url.params["maxResolution"], "PER_200MS")
            data = {"value": "60000.12", "time": 1234567890000}
            payload = {"latest_values": {"BRTI": data}} if route.endswith("latest_values") else [data]
            return httpx.Response(200, json={"payload": payload})

        with TestClient(build_app(transport=httpx.MockTransport(handler),
                                  settings={"CFB_USERNAME": "u", "CFB_API_KEY": "k"})) as c:
            self.assertEqual(c.get("/brti/latest").json()["value"], "60000.12")
            self.assertEqual(c.get("/brti/recent").status_code, 200)
            self.assertEqual(c.get("/brti/history?start=2026-11-29T12:00:00Z").status_code, 200)
            self.assertEqual(c.get("/cfb/curves?curve_id=TEST_CURVE").status_code, 200)
            self.assertEqual(c.get("/brti/history?start=2026-11-29T12:15:00Z").status_code, 422)
            self.assertEqual(c.get("/brti/live").status_code, 503)
            self.assertEqual(c.get("/docs").status_code, 200)
        self.assertEqual(seen, ["/api/v1/latest_values", "/api/v1/values",
                               "/api/v1/history/values", "/api/v1/curves"])

    def test_no_credentials(self):
        with TestClient(build_app(settings={})) as c:
            self.assertEqual(c.get("/brti/latest").status_code, 503)

    def test_rate_limit(self):
        with TestClient(build_app(transport=httpx.MockTransport(lambda _: httpx.Response(429)),
                                  settings={"CFB_USERNAME": "u", "CFB_API_KEY": "k"})) as c:
            self.assertEqual(c.get("/brti/recent").status_code, 503)

    def test_websocket(self):
        owner = self
        class Socket:
            async def send(self, message):
                owner.assertEqual(json.loads(message), {
                    "type": "subscribe", "id": "BRTI", "stream": "value", "maxResolution": "PER_200MS"})
            async def __aiter__(self):
                yield '{"type":"value","id":"other","time":123,"value":"8"}'
                yield '{"type":"value","id":"BRTI","time":1234567890000,"value":"60000.12"}'

        @asynccontextmanager
        async def socket(url, *, additional_headers):
            self.assertEqual(url, "wss://www.cfbenchmarks.com/ws/v4")
            self.assertEqual(additional_headers["Authorization"], "Basic dTpr")
            yield Socket()

        async def check():
            values = [x async for x in iter_ticks("u", "k", socket=socket)]
            self.assertEqual(len(values), 1)
            self.assertEqual(values[0]["value"], "60000.12")
            self.assertIn("received_ms", values[0])

        asyncio.run(check())

    def test_websocket_rejection(self):
        class Socket:
            async def send(self, message):
                pass
            async def __aiter__(self):
                yield '{"type":"subscribe","id":"BRTI","success":false}'
        @asynccontextmanager
        async def socket(*args, **kwargs):
            yield Socket()
        async def check():
            with self.assertRaises(ProviderResponseError):
                _ = [x async for x in iter_ticks("u", "k", socket=socket)]
        asyncio.run(check())
