"""Queue-level pause: running downloads continue, queued ones wait.

Kept apart from test_download_queue.py so fork syncs don't conflict with
upstream tests appended to that file.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from aiohttp import web

import main
from test_api import _json_request, mock_dqueue  # noqa: F401  (pytest fixture)
from test_download_queue import dq_env  # noqa: F401  (pytest fixture)
from ytdl import DownloadQueue


def _gate_download():
    download = MagicMock()
    download.canceled = False
    download.start = AsyncMock()
    download.info.title = "Gate Test"
    return download


@pytest.mark.asyncio
async def test_paused_queue_holds_new_downloads_until_resumed(dq_env):
    notifier = AsyncMock()
    dq = DownloadQueue(dq_env, notifier)
    await dq.set_paused(True)
    notifier.queue_paused.assert_awaited_with(True)
    download = _gate_download()
    with patch.object(DownloadQueue, "_post_download_cleanup", AsyncMock()):
        task = asyncio.create_task(dq._DownloadQueue__start_download(download))
        await asyncio.sleep(0.05)
        download.start.assert_not_awaited()
        await dq.set_paused(False)
        await asyncio.wait_for(task, 1)
    download.start.assert_awaited_once()
    notifier.queue_paused.assert_awaited_with(False)


@pytest.mark.asyncio
async def test_download_canceled_while_queue_paused_never_starts(dq_env):
    dq = DownloadQueue(dq_env, AsyncMock())
    await dq.set_paused(True)
    download = _gate_download()
    cleanup = AsyncMock()
    with patch.object(DownloadQueue, "_post_download_cleanup", cleanup):
        task = asyncio.create_task(dq._DownloadQueue__start_download(download))
        await asyncio.sleep(0.05)
        download.canceled = True
        await dq.set_paused(False)
        await asyncio.wait_for(task, 1)
    download.start.assert_not_awaited()
    cleanup.assert_not_awaited()


@pytest.mark.asyncio
async def test_set_paused_is_idempotent(dq_env):
    notifier = AsyncMock()
    dq = DownloadQueue(dq_env, notifier)
    await dq.set_paused(False)
    notifier.queue_paused.assert_not_awaited()
    await dq.set_paused(True)
    await dq.set_paused(True)
    assert notifier.queue_paused.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("paused", [True, False])
async def test_pause_sets_queue_gate(mock_dqueue, paused):
    resp = await main.pause(_json_request({"paused": paused}))
    assert resp.status == 200
    mock_dqueue.set_paused.assert_awaited_once_with(paused)


@pytest.mark.asyncio
@pytest.mark.parametrize("body", [{}, {"paused": "true"}, {"paused": 1}])
async def test_pause_rejects_non_boolean(mock_dqueue, body):
    with pytest.raises(web.HTTPBadRequest):
        await main.pause(_json_request(body))
    mock_dqueue.set_paused.assert_not_awaited()
