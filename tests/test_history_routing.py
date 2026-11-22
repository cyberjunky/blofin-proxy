from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from blofin_proxy import server


@pytest.mark.asyncio
@pytest.mark.parametrize('cursor', ['after', 'before'])
async def test_history_bypasses_live_book(monkeypatch, cursor):
    request = SimpleNamespace(query={cursor: '1782864000000', 'limit': '1440'})
    response = object()
    cached = AsyncMock(return_value=response)
    monkeypatch.setattr(server, '_cached_get', cached)
    # No app/live book is available: a historical request must not touch it.
    assert await server.candles(request) is response
    cached.assert_awaited_once_with(request, 60.0)
