"""Share a live P3B owner across concurrent sandbox contexts."""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from uuid import uuid4

from p3b.client import DEFAULT_ENDPOINT, Sandbox, SandboxClient
from p3b.errors import SandboxError
from p3b.types import SandboxSpec

logger = logging.getLogger(__name__)


class _Connection:
    """Keep a single owner alive through admission, execution and release."""

    def __init__(self, endpoint: str) -> None:
        self.client = SandboxClient(endpoint)
        self.owner = uuid4().hex
        self.users = 0
        self._timing = asyncio.create_task(self.client.contract())
        self._heartbeat: asyncio.Task[None] | None = None

    async def start(self) -> None:
        # One cancelled admission must not cancel discovery for the others.
        timing = await asyncio.shield(self._timing)
        if self._heartbeat is None:
            interval = timing["owner_heartbeat_interval_s"]
            ttl = timing["owner_silence_ttl_s"]
            if not (math.isfinite(ttl) and 0 < interval < ttl):
                raise SandboxError(f"Invalid P3B owner timing contract {timing!r}.")
            self._heartbeat = asyncio.create_task(self._renew(interval, min(interval, ttl / 3)))

    async def _renew(self, interval: float, timeout: float) -> None:
        loop = asyncio.get_running_loop()
        # Admission registers the owner. An immediate renewal can broadcast to the whole fleet.
        next_beat = loop.time() + interval
        while self.users:
            await asyncio.sleep(max(0.0, next_beat - loop.time()))
            next_beat = loop.time() + interval
            try:
                await asyncio.wait_for(self.client.renew_owner(self.owner), timeout=timeout)
            except Exception as exc:
                logger.warning(f"P3B owner heartbeat failed for {self.owner!r} with {exc!r}.")

    async def close(self) -> None:
        task = self._heartbeat or self._timing
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await self.client.close()


# gRPC channels belong to their event loop. Only that loop mutates a given entry.
_connections: dict[tuple[asyncio.AbstractEventLoop, str], _Connection] = {}


async def _release(key: tuple[asyncio.AbstractEventLoop, str], sandbox: Sandbox | None) -> None:
    connection = _connections[key]
    try:
        if sandbox is not None:
            await sandbox.release()
    finally:
        connection.users -= 1
        if connection.users == 0:
            # New admissions must never join a connection that is closing.
            del _connections[key]
            await connection.close()


@asynccontextmanager
async def open_sandbox(spec: SandboxSpec, *, endpoint: str = DEFAULT_ENDPOINT) -> AsyncIterator[Sandbox]:
    """
    Create one sandbox and release it on context exit.

    Overlapping calls to the same endpoint on one event loop share a client and
    owner heartbeat. The SDK sets `metadata["owner_id"]` on a copy of the spec
    and closes the connection after the last release or failed admission.
    """
    key = (asyncio.get_running_loop(), endpoint)
    connection = _connections.get(key)
    if connection is None:
        connection = _connections[key] = _Connection(endpoint)
    connection.users += 1
    sandbox = None
    try:
        await connection.start()
        request = replace(spec, metadata={**spec.metadata, "owner_id": connection.owner})
        sandbox = await connection.client.create(request)
        yield sandbox
    finally:
        # Repeated cancellation must neither interrupt cleanup nor hide a release failure.
        cleanup = asyncio.create_task(_release(key, sandbox))
        cancellation = None
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError as exc:
                cancellation = exc
        cleanup.result()
        if cancellation is not None:
            raise cancellation
