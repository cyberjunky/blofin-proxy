"""candles route: a book the WS stopped updating is reseeded from REST, never served."""

import asyncio
import json
import time

from aiohttp.test_utils import TestClient, TestServer

from blofin_proxy.cache import CandleBook, TTLCache
from blofin_proxy.server import make_app


class FakeUpstream:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def request(self, method, path, query_string=None, body=None, headers=None):
        self.calls.append(query_string or "")
        data = [["9000", "1", "1", "1", "1", "1", "1", "1", "1"]]
        return 200, {"Content-Type": "application/json"}, json.dumps({"code": "0", "data": data}).encode()


async def _get(app, url):
    async with TestClient(TestServer(app)) as client:
        resp = await client.get(url)
        return resp.status, await resp.json()


def test_fresh_book_served_without_upstream():
    up, book = FakeUpstream(), CandleBook()
    now = str(int(time.time() * 1000) // 300_000 * 300_000)
    book.seed("BTC-USDT", "5m", [[now, "2", "2", "2", "2", "2", "2", "2", "2"]])
    app = make_app(upstream=up, cache=TTLCache(), book=book, feed=None)
    status, body = asyncio.run(_get(app, "/api/v1/market/candles?instId=BTC-USDT&bar=5m&limit=5"))
    assert status == 200
    assert body["data"][0][0] == now
    assert up.calls == []


def test_stale_book_is_reseeded_not_served():
    up, book = FakeUpstream(), CandleBook()
    book.seed("BTC-USDT", "5m", [["1000", "2", "2", "2", "2", "2", "2", "2", "2"]])
    app = make_app(upstream=up, cache=TTLCache(), book=book, feed=None)
    status, body = asyncio.run(_get(app, "/api/v1/market/candles?instId=BTC-USDT&bar=5m&limit=5"))
    assert status == 200
    assert body["data"][0][0] == "9000"
    assert up.calls == ["instId=BTC-USDT&bar=5m&limit=5"]
