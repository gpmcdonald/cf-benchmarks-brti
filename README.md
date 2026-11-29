# CME CF Benchmarks add-on for Torie

A **read-only** Python client and a separate local FastAPI server. It will not change the existing app or place orders. It connects directly to CF Benchmarks, not Kalshi, and has no live-data fallback to a different venue.

## 1. Install and test on Windows

From the GitHub page choose **Code → Download ZIP**, then **Extract All** in File Explorer. Or run `git clone https://github.com/gpmcdonald/cf-benchmarks-brti.git`. Open the resulting folder until you see `main.py`; type `powershell` in the File Explorer address bar and press Enter. With Python 3.12 installed, run:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m unittest -v
```

The tests use fake data and do not need a key. The virtual environment keeps the dependencies separate from your existing app. No activation or execution policy changes are needed.

## 2. Plug in your licensed credentials

Request the live BRTI feed and the REST entitlements you need via [BRTI Usage & Licensing](https://www.cfbenchmarks.com/data/indices/BRTI). Historical access is a separate entitlement. Check your agreement before redistributing data, storing it, or using it to settle a product.

```powershell
$env:CFB_USERNAME = Read-Host "CF Benchmarks username"
$secret = Read-Host "CF Benchmarks API key" -AsSecureString
$env:CFB_API_KEY = [System.Net.NetworkCredential]::new("", $secret).Password
Remove-Variable secret
$env:CFB_ENABLE_STREAM = "1"
.\.venv\Scripts\python.exe -m uvicorn main:app --host 127.0.0.1 --port 8010 --workers 1
```

Use one process so there's one upstream WebSocket connection. Set `CFB_ENABLE_STREAM` to `0` for REST only. After you stop the server with Ctrl+C, clear the key with `Remove-Item Env:CFB_API_KEY`. Don't put credentials in the browser UI, source code, or Git. This API is for local use; it doesn't authenticate downstream callers and should not be exposed publicly as-is.

## 3. Pull each dataset

The [CME CF product catalog](https://www.cfbenchmarks.com/documentation/products/cme-cf) selection covered here contains **103 IDs**: 35 real-time indexes (RTIs) and 68 reference rates. The catalog includes quote currencies explicitly: for example, `ETHBTC_USDRTI` is ETH/BTC.

- `GET /cfb/products` lists all included IDs without a key.
- `GET /cfb/latest?ids=BRTI,ETHUSD_RTI,BRRNY` returns the latest values, or pass `ids=ALL` to request all in batches of at most 30. Inspect `missing`; if the provider denies a whole batch, use individual IDs to narrow it down. Inclusion in the catalog does not mean the key is licensed for that product.
- `GET /cfb/index/{index_id}/latest`, `/recent`, and `/history` work for each catalog ID. History uses HOUR/DAY for an RTI, MONTH/YEAR for a reference rate; supply a matching UTC boundary. Reference rates are daily observations, not live spot ticks.
- To stream more than Bitcoin, set `$env:CFB_STREAM_IDS = "BRTI,ETHUSD_RTI,SOLUSD_RTI"` **before** starting Uvicorn, or set it to `"ALL"` for all entitled RTIs in this catalog. The worker checks what the API key can access and requests the subsecond option only where advertised. Inspect `/cfb/stream-status` and read `/cfb/index/ETHUSD_RTI/live` for a selected RTI. Keep one Uvicorn worker. Leaving the variable unset keeps the original BRTI-only stream default.
- The original `/brti/*` routes still work. Curve IDs remain a separate licensed dataset.

Open http://127.0.0.1:8010/docs and use Try it out.

| Local route | Direct upstream pull |
|---|---|
| GET /health | Reports whether REST is configured and current stream status. |
| GET /brti/latest | [Latest Values](https://docs.cfbenchmarks.com/api/rest/latest-values/), one BRTI observation. |
| GET /brti/recent | [Recent Values](https://docs.cfbenchmarks.com/api/rest/values/), up to about one hour for BRTI. Useful for gaps. |
| GET /brti/history?start=2026-11-29T12:00:00Z&timespan=HOUR | [Historical Values](https://docs.cfbenchmarks.com/api/rest/historical-values/). Use a UTC hour boundary, or UTC midnight with DAY. |
| GET /brti/live | Cached latest tick from the [200 ms Value stream](https://docs.cfbenchmarks.com/api/websocket/value/); check `fresh` before using it. Includes feed and receive timestamps in milliseconds. |
| GET /cfb/curves?curve_id=YOUR_CURVE_ID | [Published Curves](https://docs.cfbenchmarks.com/api/rest/curves/) requires a separately supported curve ID. It is not the BRTI spot stream. |

Start with `/brti/latest` to verify access and then `/brti/live` for the running stream. The worker reconnects with backoff and marks cached data stale. It does **not** automatically replay gaps; when needed, pull `/brti/recent` and reconcile using source timestamps and amendments. The 200 ms setting controls which observations CF Benchmarks sends, not network latency.

## 4. Connect the existing app

For the smallest change, have the existing app's **server-side** Python call the loopback endpoint at port 8010 and feed the returned data into the existing calculations. Use `Decimal(value)` for prices and keep timestamps with the calculation. Read cached `/brti/live` for repeated updates instead of repeatedly polling upstream REST. Alternatively, import `CFBenchmarks` or `iter_ticks` from `cf_brti.py` in the current backend and handle startup/shutdown there; choose one worker, not both. The curve route is optional.

No Kalshi credentials, AI model, or MCP are required. No licensed live account was used in testing. Mock tests cover the four REST requests and WebSocket message handling.
