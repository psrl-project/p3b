"""Check the lifetime of SDK managed sandboxes without a running daemon."""

import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest
from p3b import SandboxError, SandboxSpec, Source, open_sandbox
from p3b import session as managed

pytestmark = pytest.mark.asyncio
SPEC = SandboxSpec(source=Source.image("task"), metadata={"task": "a", "owner_id": "caller"})


def _client():
    client = AsyncMock()
    client.contract.return_value = {"owner_heartbeat_interval_s": 30, "owner_silence_ttl_s": 90}
    client.create.side_effect = lambda spec: AsyncMock(sandbox_id=spec.workflow_id)
    return client


@pytest.fixture
def client():
    return _client()


@pytest.fixture(autouse=True)
def clients(monkeypatch, client):
    created = []

    def connect(endpoint):
        created.append(_client() if created else client)
        return created[-1]

    monkeypatch.setattr(managed, "SandboxClient", connect)
    yield created
    assert not managed._connections, "Every connection must be removed when its last scope exits."
    for connection in created:
        connection.close.assert_awaited_once_with()


async def test_independent_handles_share_one_owner_until_the_last_exit(clients):
    async with open_sandbox(SPEC, endpoint="one") as first:
        async with open_sandbox(replace(SPEC, workflow_id="second"), endpoint="one") as second:
            assert first is not second, "Concurrent requests need distinct handles."
            assert len(clients) == 1, "One endpoint needs just one client."
            (client,) = clients
            client.contract.assert_awaited_once_with()
            one, two = (call.args[0] for call in client.create.await_args_list)
            owner = one.metadata["owner_id"]
            assert owner and owner != "caller", "The SDK must generate the owner."
            assert one.metadata == two.metadata == {"task": "a", "owner_id": owner}, "Owners must match."
            assert SPEC.metadata["owner_id"] == "caller", "The input spec must be immutable."
        second.release.assert_awaited_once_with()
        first.release.assert_not_awaited()
        client.close.assert_not_awaited()
        client.renew_owner.assert_not_awaited()
        async with open_sandbox(SPEC, endpoint="two"):
            other = clients[1].create.await_args.args[0].metadata["owner_id"]
            assert other != owner, "Different endpoints need independent leases."
    first.release.assert_awaited_once_with()
    client.close.assert_awaited_once_with()
    async with open_sandbox(SPEC, endpoint="one"):
        assert len(clients) == 3, "The next execution must not reuse a closed connection."


async def test_queued_admission_keeps_the_client_alive_until_cancelled(clients):
    waiting = asyncio.Event()

    async def blocked(spec):
        waiting.set()
        await asyncio.Event().wait()

    async def episode():
        async with open_sandbox(SPEC):
            pytest.fail("Cancelled admission must not yield a sandbox.")

    async with open_sandbox(SPEC) as initial:
        (client,) = clients
        client.create.side_effect = blocked
        pending = asyncio.create_task(episode())
        await asyncio.wait_for(waiting.wait(), timeout=2)
    initial.release.assert_awaited_once_with()
    client.close.assert_not_awaited()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending


@pytest.mark.parametrize("stage", ["contract", "timing", "create", "release"])
async def test_failures_release_the_connection_and_allow_retry(clients, client, stage):
    if stage == "timing":
        client.contract.return_value["owner_silence_ttl_s"] = 0
    elif stage == "release":
        client.create.side_effect = None
        client.create.return_value.release.side_effect = SandboxError("Release failed.")
    else:
        getattr(client, stage).side_effect = SandboxError("Admission failed.")
    with pytest.raises(SandboxError):
        async with open_sandbox(SPEC):
            assert stage == "release", "Only a release failure may follow admission."
    client.close.assert_awaited_once_with()
    if stage in {"timing", "contract"}:
        client.create.assert_not_awaited()
    async with open_sandbox(SPEC):
        assert len(clients) == 2, "A fresh client must be available after errors."


@pytest.mark.parametrize("release_fails", [False, True])
async def test_repeated_cancellation_waits_for_release_and_close(clients, release_fails):
    releasing = asyncio.Event()
    finish = asyncio.Event()

    async def release():
        releasing.set()
        await finish.wait()
        if release_fails:
            raise SandboxError("Release failed.")

    async def episode():
        async with open_sandbox(SPEC) as handle:
            handle.release.side_effect = release

    task = asyncio.create_task(episode())
    try:
        await asyncio.wait_for(releasing.wait(), timeout=2)
        for _ in range(3):
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done(), "Cancellation must wait for the same release."
        clients[0].close.assert_not_awaited()
        finish.set()
        with pytest.raises(SandboxError if release_fails else asyncio.CancelledError):
            await task
    finally:
        finish.set()
        await asyncio.gather(task, return_exceptions=True)


async def test_heartbeat_survives_a_transient_failure_and_stops_on_exit(client):
    client.contract.return_value = {"owner_heartbeat_interval_s": 0.01, "owner_silence_ttl_s": 0.03}
    renewed = asyncio.Event()

    async def renew(owner):
        if client.renew_owner.await_count == 1:
            raise SandboxError("Transient error.")
        renewed.set()

    client.renew_owner.side_effect = renew
    async with open_sandbox(SPEC):
        await asyncio.wait_for(renewed.wait(), timeout=2)
        owner = client.create.await_args.args[0].metadata["owner_id"]
        client.renew_owner.assert_awaited_with(owner)
    count = client.renew_owner.await_count
    await asyncio.sleep(0.04)
    assert client.renew_owner.await_count == count, "The last exit must stop heartbeat traffic."


async def test_concurrent_admissions_share_discovery_failure(client):
    async def unavailable():
        await asyncio.sleep(0)
        raise SandboxError("Unavailable.")

    async def episode():
        with pytest.raises(SandboxError, match="Unavailable"):
            async with open_sandbox(SPEC):
                pytest.fail("An unavailable service must reject every admission.")

    client.contract.side_effect = unavailable
    await asyncio.gather(*(episode() for _ in range(10)))
    client.contract.assert_awaited_once_with()
    client.create.assert_not_awaited()


async def test_cancelling_first_admission_preserves_shared_discovery(client):
    started = asyncio.Event()
    ready = asyncio.Event()

    async def discover():
        started.set()
        await ready.wait()
        return {"owner_heartbeat_interval_s": 30, "owner_silence_ttl_s": 90}

    async def episode():
        async with open_sandbox(SPEC) as handle:
            return handle

    client.contract.side_effect = discover
    first = asyncio.create_task(episode())
    await asyncio.wait_for(started.wait(), timeout=2)
    second = asyncio.create_task(episode())
    try:
        await asyncio.sleep(0)
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        client.close.assert_not_awaited()
        ready.set()
        handle = await asyncio.wait_for(second, timeout=2)
        client.contract.assert_awaited_once_with()
        client.create.assert_awaited_once()
        handle.release.assert_awaited_once_with()
    finally:
        ready.set()
        await asyncio.gather(first, second, return_exceptions=True)


async def test_last_exit_cancels_unfinished_discovery(client):
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def discover():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    async def episode():
        async with open_sandbox(SPEC):
            pytest.fail("Cancelled admission must not yield a sandbox.")

    client.contract.side_effect = discover
    task = asyncio.create_task(episode())
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped.is_set(), "Connection cleanup must wait for discovery to stop."
    client.create.assert_not_awaited()
