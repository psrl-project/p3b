"""Share a client and owner heartbeat across live sandbox handles."""

from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Callable
from typing import TYPE_CHECKING, TypeAlias
from uuid import uuid4

from p3b.errors import SandboxError

if TYPE_CHECKING:
    from p3b.client import SandboxClient

logger = logging.getLogger(__name__)

_Key: TypeAlias = tuple[asyncio.AbstractEventLoop, str, str | None]


class _Connection:
    """Keep a single owner alive through admission, execution and release."""

    def __init__(self, key: _Key, client: SandboxClient) -> None:
        self._key = key
        self.client = client
        self.owner = key[2] or uuid4().hex
        self.users = 0
        self._timing = asyncio.create_task(self.client.contract())
        self._heartbeat: asyncio.Task[None] | None = None

    @classmethod
    def acquire(
        cls,
        endpoint: str,
        connect: Callable[[str], SandboxClient],
        owner: str | None = None,
    ) -> _Connection:
        """Count pending admissions and reconnect transferred handles with their original owner."""
        loop = asyncio.get_running_loop()
        key = (loop, endpoint, None)
        connection = _connections.get(key)
        if owner is not None and (connection is None or connection.owner != owner):
            key = (loop, endpoint, owner)
            connection = _connections.get(key)
        if connection is None:
            connection = _connections[key] = cls(key, connect(endpoint))
        connection.users += 1
        return connection

    async def start(self) -> None:
        if self._heartbeat is not None:
            return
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
            except (SandboxError, asyncio.TimeoutError) as exc:
                logger.warning(f"P3B owner heartbeat failed for {self.owner!r} with {exc!r}.")

    def drop_local(self) -> None:
        """Drop a discarded copy's local connection without releasing the remote sandbox."""
        loop = self._key[0]
        if not loop.is_closed():
            loop.call_soon_threadsafe(self._schedule_release)

    def _schedule_release(self) -> None:
        cleanup = asyncio.create_task(self.release())
        cleanup.add_done_callback(_report_cleanup)

    async def release(self) -> None:
        """Close the transport only after the last admission or sandbox has finished."""
        self.users -= 1
        if self.users:
            return
        # New admissions must never join a connection that is closing.
        del _connections[self._key]
        task = self._heartbeat or self._timing
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await self.client.close()


# gRPC channels belong to their event loop. Only that loop mutates a given entry.
_connections: dict[_Key, _Connection] = {}


def _report_cleanup(task: asyncio.Task[None]) -> None:
    if not task.cancelled() and (error := task.exception()) is not None:
        logger.warning(f"P3B connection cleanup failed with {error!r}.")


async def _wait_for_cleanup(cleanup: asyncio.Task[None]) -> None:
    """Defer caller cancellation until cleanup completes and surface any cleanup failure."""
    cancellation = None
    while not cleanup.done():
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError as exc:
            cancellation = exc
    cleanup.result()
    if cancellation is not None:
        raise cancellation
