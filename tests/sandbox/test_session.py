"""Check the lifetime of SDK managed sandboxes without a running daemon."""

import asyncio
import pickle
from dataclasses import replace
from unittest.mock import AsyncMock, call, patch

import pytest
from p3b import (
    AgentEndpoint,
    Capabilities,
    SandboxError,
    SandboxHandle,
    SandboxRef,
    SandboxSessionLost,
    SandboxSpec,
    Source,
)
from p3b import session as managed

pytestmark = pytest.mark.asyncio
SPEC = SandboxSpec(source=Source.image("task"), metadata={"task": "a", "owner_id": "caller"})


def _client():
    client = AsyncMock()
    client.contract.return_value = {"owner_heartbeat_interval_s": 30, "owner_silence_ttl_s": 90}
    client.create.side_effect = lambda spec: SandboxHandle(
        client, SandboxRef("docker", spec.workflow_id or "first"), Capabilities(), AgentEndpoint()
    )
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

    monkeypatch.setattr("p3b.client.SandboxClient", connect)
    yield created
    assert not managed._connections, "Every connection must be removed after the final release."
    for connection in created:
        connection.close.assert_awaited_once_with()


async def test_independent_handles_share_one_owner_until_the_last_termination(clients):
    first = await SandboxHandle.create(SPEC, endpoint="one")
    second = await SandboxHandle.create(replace(SPEC, workflow_id="second"), endpoint="one")
    assert first is not second, "Concurrent requests need distinct handles."
    assert len(clients) == 1, "One endpoint needs just one client."
    (client,) = clients
    client.contract.assert_awaited_once_with()
    one, two = (entry.args[0] for entry in client.create.await_args_list)
    owner = one.metadata["owner_id"]
    assert owner and owner != "caller", "The SDK must generate the owner."
    assert one.metadata == two.metadata == {"task": "a", "owner_id": owner}, "Owners must match."
    assert SPEC.metadata["owner_id"] == "caller", "The input spec must be immutable."

    await first.terminate()
    await first.terminate()
    client._release.assert_awaited_once_with(first.ref)
    client.close.assert_not_awaited()
    client.renew_owner.assert_not_awaited()
    await second.exec("pwd")
    client._exec.assert_awaited_once()
    other = await SandboxHandle.create(SPEC, endpoint="two")
    assert clients[1].create.await_args.args[0].metadata["owner_id"] != owner, "Endpoints need separate leases."
    await other.terminate()
    await second.terminate()
    assert client._release.await_args_list == [call(first.ref), call(second.ref)], "Release each handle once."
    client.close.assert_awaited_once_with()
    fresh = await SandboxHandle.create(SPEC, endpoint="one")
    assert len(clients) == 3, "The next execution must not reuse a closed connection."
    await fresh.terminate()


async def test_queued_admission_keeps_the_client_alive_until_cancelled(client):
    waiting = asyncio.Event()

    async def blocked(spec):
        waiting.set()
        await asyncio.Event().wait()

    initial = await SandboxHandle.create(SPEC)
    client.create.side_effect = blocked
    pending = asyncio.create_task(SandboxHandle.create(SPEC))
    await asyncio.wait_for(waiting.wait(), timeout=2)
    await initial.terminate()
    client._release.assert_awaited_once_with(initial.ref)
    client.close.assert_not_awaited()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    client._release.assert_awaited_once_with(initial.ref)


@pytest.mark.parametrize("stage", ["contract", "timing", "create", "release"])
async def test_failures_release_the_connection_and_allow_retry(clients, client, stage):
    if stage == "timing":
        client.contract.return_value["owner_silence_ttl_s"] = 0
    elif stage == "release":
        client._release.side_effect = SandboxError("Release failed.")
    else:
        getattr(client, stage).side_effect = SandboxError("Admission failed.")
    with pytest.raises(SandboxError):
        handle = await SandboxHandle.create(SPEC)
        assert stage == "release", "Only a release failure may follow admission."
        await handle.terminate()
    client.close.assert_awaited_once_with()
    if stage in {"timing", "contract"}:
        client.create.assert_not_awaited()
    if stage != "release":
        client._release.assert_not_awaited()
    fresh = await SandboxHandle.create(SPEC)
    assert len(clients) == 2, "A fresh client must be available after errors."
    await fresh.terminate()


@pytest.mark.parametrize("release_fails", [False, True])
async def test_concurrent_termination_and_repeated_cancellation_wait_for_release(client, release_fails):
    releasing = asyncio.Event()
    finish = asyncio.Event()

    async def release(ref):
        releasing.set()
        await finish.wait()
        if release_fails:
            raise SandboxError("Release failed.")

    handle = await SandboxHandle.create(SPEC)
    client._release.side_effect = release
    task = asyncio.create_task(handle.terminate())
    await asyncio.wait_for(releasing.wait(), timeout=2)
    other = asyncio.create_task(handle.terminate())
    try:
        for _ in range(3):
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done() and not other.done(), "Both callers must wait for the same release."
        client.close.assert_not_awaited()
        with pytest.raises(SandboxSessionLost) as error:
            await handle.exec("late")
        assert error.value.sandbox_id == handle.sandbox_id, "A late call must identify the terminated sandbox."
        client._exec.assert_not_awaited()
        finish.set()
        with pytest.raises(SandboxError if release_fails else asyncio.CancelledError):
            await task
        if release_fails:
            with pytest.raises(SandboxError, match="Release failed"):
                await other
            with pytest.raises(SandboxError, match="Release failed"):
                await handle.terminate()
        else:
            await other
            await handle.terminate()
        client._release.assert_awaited_once_with(handle.ref)
        client.close.assert_awaited_once_with()
    finally:
        finish.set()
        await asyncio.gather(task, other, return_exceptions=True)


async def test_explicit_client_owns_its_connection(client):
    handle = await client.create(SPEC)
    await asyncio.gather(handle.terminate(), handle.terminate())
    client._release.assert_awaited_once_with(handle.ref)
    client.close.assert_not_awaited()
    await client.close()


async def test_heartbeat_survives_a_transient_failure_and_stops_on_termination(client):
    client.contract.return_value = {"owner_heartbeat_interval_s": 0.01, "owner_silence_ttl_s": 0.03}
    renewed = asyncio.Event()

    async def renew(owner):
        if client.renew_owner.await_count == 1:
            raise SandboxError("Transient error.")
        renewed.set()

    client.renew_owner.side_effect = renew
    handle = await SandboxHandle.create(SPEC)
    try:
        await asyncio.wait_for(renewed.wait(), timeout=2)
        owner = client.create.await_args.args[0].metadata["owner_id"]
        client.renew_owner.assert_awaited_with(owner)
    finally:
        await handle.terminate()
    count = client.renew_owner.await_count
    await asyncio.sleep(0.04)
    assert client.renew_owner.await_count == count, "The last termination must stop heartbeat traffic."


async def test_concurrent_admissions_share_discovery_failure(client):
    async def unavailable():
        await asyncio.sleep(0)
        raise SandboxError("Unavailable.")

    async def episode():
        with pytest.raises(SandboxError, match="Unavailable"):
            await SandboxHandle.create(SPEC)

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

    client.contract.side_effect = discover
    first = asyncio.create_task(SandboxHandle.create(SPEC))
    await asyncio.wait_for(started.wait(), timeout=2)
    second = asyncio.create_task(SandboxHandle.create(SPEC))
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
        await handle.terminate()
        client._release.assert_awaited_once_with(handle.ref)
    finally:
        ready.set()
        await asyncio.gather(first, second, return_exceptions=True)


async def test_last_cancellation_stops_unfinished_discovery(client):
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def discover():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    client.contract.side_effect = discover
    task = asyncio.create_task(SandboxHandle.create(SPEC))
    await asyncio.wait_for(started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped.is_set(), "Connection cleanup must wait for discovery to stop."
    client.create.assert_not_awaited()


async def test_transferred_copy_renews_the_original_lease_and_closes_its_own_connection(client, clients):
    closed = asyncio.Event()
    client.close.side_effect = lambda: closed.set()
    sender = await SandboxHandle.create(SPEC)
    owner = client.create.await_args.args[0].metadata["owner_id"]
    wire = pickle.dumps(sender)
    del sender
    await asyncio.wait_for(closed.wait(), timeout=2)
    client._release.assert_not_awaited()

    receiver = pickle.loads(wire)
    assert len(clients) == 1, "Unpickling must not open a channel in a deserializer thread."
    renewed = asyncio.Event()
    receiving_client = _client()

    async def renew(identity):
        assert identity == owner, "A handoff must preserve the original lease identity."
        if receiving_client.renew_owner.await_count >= 3:
            renewed.set()

    receiving_client.contract.return_value = {"owner_heartbeat_interval_s": 0.01, "owner_silence_ttl_s": 0.03}
    receiving_client.renew_owner.side_effect = renew

    def connect(endpoint):
        clients.append(receiving_client)
        return receiving_client

    with patch("p3b.client.SandboxClient", connect):
        await receiver.status()
        await asyncio.wait_for(renewed.wait(), timeout=2)
        await receiver.terminate()
    receiving_client.create.assert_not_awaited()
    receiving_client._release.assert_awaited_once_with(receiver.ref)
    receiving_client.close.assert_awaited_once_with()


async def test_termination_without_receiver_io_needs_no_discovery(client, clients):
    closed = asyncio.Event()
    client.close.side_effect = lambda: closed.set()
    sender = await SandboxHandle.create(SPEC)
    receiver = pickle.loads(pickle.dumps(sender))
    del sender
    await asyncio.wait_for(closed.wait(), timeout=2)
    await receiver.terminate()
    client._release.assert_not_awaited()
    remote = clients[-1]
    remote.contract.assert_not_awaited()
    remote._release.assert_awaited_once_with(receiver.ref)
    remote.close.assert_awaited_once_with()


async def test_nontransferable_handles_fail_before_serialization(client):
    direct = await client.create(SPEC)
    with pytest.raises(TypeError, match="Only live handles"):
        pickle.dumps(direct)
    await direct.terminate()
    handle = await SandboxHandle.create(SPEC)
    await handle.terminate()
    with pytest.raises(TypeError, match="Only live handles"):
        pickle.dumps(handle)
