"""Verify gRPC SandboxClient preserves structured failure attribution and binary transfers."""

from __future__ import annotations

import asyncio
import pickle
import socket

import grpc
import pytest
import pytest_asyncio
from p3b import Feature, SandboxClient, SandboxHandle, SandboxSpec, Source
from p3b._pb import sandbox_pb2 as pb
from p3b._pb import sandbox_pb2_grpc as pb_grpc
from p3b.client import ERROR_TRAILER_KEY
from p3b.errors import (
    SandboxCapacityTimeout,
    SandboxCommandTimeout,
    SandboxPathNotFound,
    SandboxSessionLost,
    SandboxTransportError,
)

pytestmark = pytest.mark.asyncio
SPEC = SandboxSpec(source=Source.image("task"))


class _FakeControlServicer(pb_grpc.SandboxControlServicer):
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.exec_mode = "ok"
        self.refusal = None
        self.created = []
        self.released = []

    async def Contract(self, request, context):
        return pb.ContractReport(owner_heartbeat_interval_s=30, owner_silence_ttl_s=90)

    async def Create(self, request, context):
        self.created.append(request.spec)
        if self.refusal:
            status, code = self.refusal
            if code:
                detail = pb.ErrorDetail(code=code)
                context.set_trailing_metadata(((ERROR_TRAILER_KEY, detail.SerializeToString()),))
            await context.abort(status, "Admission refused.")
        return pb.CreateResponse(handle=pb.SandboxHandle(backend="docker", sandbox_id="sb-9", node_id="node-a"))

    async def Release(self, request, context):
        self.released.append(request)
        return pb.Empty()

    async def Exec(self, request, context):
        if self.exec_mode == "command_timeout":
            detail = pb.ErrorDetail(code="command_timeout", sandbox_preserved=True)
            context.set_trailing_metadata(((ERROR_TRAILER_KEY, detail.SerializeToString()),))
            await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "stopped at its budget")
        if self.exec_mode == "session_lost":
            detail = pb.ErrorDetail(
                code="session_lost",
                exit_reason="oom",
                exit_code=137,
                state_error="OOMKilled",
            )
            context.set_trailing_metadata(((ERROR_TRAILER_KEY, detail.SerializeToString()),))
            await context.abort(grpc.StatusCode.NOT_FOUND, "sandbox gone")
        if self.exec_mode == "hang":
            await asyncio.sleep(5)
        return pb.ExecResponse(exit_code=0, stdout=f"ok:{request.command}", stderr="")

    async def WriteBytes(self, request, context):
        self.files[request.path] = bytes(request.data)
        return pb.Empty()

    async def ReadBytes(self, request, context):
        if request.path not in self.files:
            detail = pb.ErrorDetail(code="path_not_found")
            context.set_trailing_metadata(((ERROR_TRAILER_KEY, detail.SerializeToString()),))
            await context.abort(grpc.StatusCode.NOT_FOUND, f"missing {request.path}")
        return pb.ReadBytesResponse(data=self.files[request.path])


@pytest_asyncio.fixture
async def service():
    servicer = _FakeControlServicer()
    server = grpc.aio.server()
    pb_grpc.add_SandboxControlServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield servicer, f"127.0.0.1:{port}"
    finally:
        await server.stop(grace=0)


@pytest_asyncio.fixture
async def handle(service):
    servicer, endpoint = service
    sandbox = await SandboxHandle.create(SPEC, endpoint=endpoint)
    try:
        yield sandbox
    finally:
        await sandbox.terminate()
        assert len(servicer.released) == 1, "Each sandbox needs one release RPC."


async def test_command_timeout_preserves_classification_and_flag(service, handle):
    servicer, _ = service
    servicer.exec_mode = "command_timeout"
    with pytest.raises(SandboxCommandTimeout) as caught:
        await handle.exec("sleep 30", timeout_s=30)
    assert not isinstance(caught.value, SandboxTransportError), "A command timeout has a known outcome."
    assert caught.value.sandbox_preserved is True, "A stopped command can leave its sandbox running."


async def test_session_lost_carries_exit_attribution(service, handle):
    servicer, _ = service
    servicer.exec_mode = "session_lost"
    with pytest.raises(SandboxSessionLost) as caught:
        await handle.exec("echo hi", timeout_s=5)
    assert caught.value.sandbox_id == "sb-9", "Attribute failure to the sandbox."
    assert caught.value.exit_reason == "oom", "Preserve the exit reason."
    assert caught.value.exit_code == 137, "Preserve the runtime exit code."
    assert caught.value.state_error == "OOMKilled", "Preserve the runtime evidence."


async def test_binary_read_write_and_path_not_found(handle):
    payload = bytes([0, 1, 255, 254]) + b"binary-payload" + bytes([0])
    await handle.write_bytes("data.bin", payload)
    assert await handle.read_bytes("data.bin") == payload, "Round trip binary data."
    with pytest.raises(SandboxPathNotFound):
        await handle.read_bytes("missing.bin")


async def test_unreachable_service_is_a_transport_fault():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = int(probe.getsockname()[1])
    with pytest.raises(SandboxTransportError):
        await SandboxHandle.create(SPEC, endpoint=f"127.0.0.1:{port}")


async def test_silent_service_is_a_transport_fault(service, handle, monkeypatch):
    servicer, _ = service
    servicer.exec_mode = "hang"
    monkeypatch.setattr("p3b.client.EXEC_REPLY_GRACE_S", 0.05)
    with pytest.raises(SandboxTransportError):
        await handle.exec("sleep 10", timeout_s=0.1)


async def test_another_event_loop_uses_and_terminates_the_same_sandbox(service):
    servicer, endpoint = service
    handle = await SandboxHandle.create(SPEC, endpoint=endpoint)
    await handle.write_bytes("state", b"ready")
    payload = pickle.dumps(handle)
    del handle

    async def verify():
        received = pickle.loads(payload)
        try:
            assert await received.read_bytes("state") == b"ready", "The receiver must see the same filesystem."
            assert (await received.exec("pwd")).stdout == "ok:pwd", "Use the receiver's transport."
        finally:
            await received.terminate()

    await asyncio.to_thread(asyncio.run, verify())
    assert len(servicer.created) == 1, "Transfer cannot allocate another sandbox."
    assert servicer.released == [pb.SandboxHandle(backend="docker", sandbox_id="sb-9", node_id="node-a")], (
        "The receiver must release the original sandbox."
    )


async def test_guest_requests_both_mounts_and_kvm(service):
    servicer, endpoint = service
    spec = SandboxSpec(source=Source.image("guest"), required_features=frozenset({Feature.KVM, Feature.HOST_MOUNT}))
    sandbox = await SandboxHandle.create(spec, endpoint=endpoint)
    try:
        assert set(servicer.created[0].required_features) == {pb.KVM, pb.HOST_MOUNT}, "Missing guest requirements."
    finally:
        await sandbox.terminate()


async def test_explicit_client_retains_control_of_its_connection(service):
    servicer, endpoint = service
    client = SandboxClient(endpoint)
    try:
        handle = await client.create(SPEC)
        assert isinstance(handle, SandboxHandle), "Direct clients return the same handle type."
        await handle.terminate()
        await client.contract()
        assert "owner_id" not in servicer.created[0].metadata, "Direct clients supply their own identity."
    finally:
        await client.close()


@pytest.mark.parametrize(
    ("status", "code", "retryable"),
    [
        (grpc.StatusCode.RESOURCE_EXHAUSTED, "", True),
        (grpc.StatusCode.FAILED_PRECONDITION, "", False),
        (grpc.StatusCode.UNKNOWN, "capacity_timeout", True),
        (grpc.StatusCode.UNKNOWN, "cannot_admit", False),
    ],
)
async def test_only_temporary_capacity_errors_can_be_retried(service, status, code, retryable):
    servicer, endpoint = service
    servicer.refusal = (status, code)
    with pytest.raises(SandboxCapacityTimeout) as error:
        await SandboxHandle.create(SPEC, endpoint=endpoint)
    assert error.value.retryable is retryable, "Preserve the service admission decision."
    assert not servicer.released, "A rejected admission does not allocate a sandbox."
