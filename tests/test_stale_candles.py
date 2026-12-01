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
    book.seed("BTC-USDT", "5m", [[now, "2", "2", "2", "2", "2", "2", "2", "2"]], depth=5)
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


class DeepUpstream(FakeUpstream):
    """Answers with as many fresh 5m rows as asked for, up to `available`."""

    def __init__(self, available: int) -> None:
        super().__init__()
        self.available = available

    async def request(self, method, path, query_string=None, body=None, headers=None):
        self.calls.append(query_string or "")
        limit = int(dict(kv.split("=") for kv in query_string.split("&"))["limit"])
        now = int(time.time() * 1000) // 300_000 * 300_000
        n = min(limit, self.available)
        data = [[str(now - i * 300_000), "1", "1", "1", "1", "1", "1", "1", "1"] for i in range(n)]
        return 200, {"Content-Type": "application/json"}, json.dumps({"code": "0", "data": data}).encode()


async def _get_many(app, urls):
    out = []
    async with TestClient(TestServer(app)) as client:
        for url in urls:
            resp = await client.get(url)
            out.append(len((await resp.json())["data"]))
    return out


def test_deeper_request_reseeds_once_at_that_depth():
    up, book = DeepUpstream(5000), CandleBook()
    app = make_app(upstream=up, cache=TTLCache(), book=book, feed=None)
    url = "/api/v1/market/candles?instId=BTC-USDT&bar=5m&limit="
    got = asyncio.run(_get_many(app, [url + "300", url + "1000", url + "1000", url + "300", url + "5000"]))
    # 300 first, then a 1000-candle frame is served in full, not cut to 300;
    # a smaller request afterwards does not shrink the book; the cap is 1440.
    assert got == [300, 1000, 1000, 300, 1440]
    assert up.calls == [
        "instId=BTC-USDT&bar=5m&limit=300",
        "instId=BTC-USDT&bar=5m&limit=1000",
        "instId=BTC-USDT&bar=5m&limit=1440",
    ]


def test_short_history_is_not_reseeded_every_request():
    # A new listing has fewer candles than asked for: one seed, then served from the book.
    up, book = DeepUpstream(120), CandleBook()
    app = make_app(upstream=up, cache=TTLCache(), book=book, feed=None)
    url = "/api/v1/market/candles?instId=NEW-USDT&bar=5m&limit=1000"
    assert asyncio.run(_get_many(app, [url, url, url])) == [120, 120, 120]
    assert up.calls == ["instId=NEW-USDT&bar=5m&limit=1000"]
