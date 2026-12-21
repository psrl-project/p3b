# `p3b` (`sandboxd`)

Two-plane, HTTP/2-multiplexed gRPC sandbox service and Python SDK for RL rollouts.

## Architecture

- **Control plane (`SandboxControl`)**: Admission, cross-backend quota accounting, fleet monitoring, placement, and owner liveness.
- **Node plane (`SandboxNode`)**: Per-node admission authority, cgroup isolation, elastic memory/CPU bounds, runtime reconciliation, and direct data-plane `Exec` / `ReadBytes` / `WriteBytes` for agentless sandboxes.
- **Direct data plane**: `Create` returns the sandbox's `AgentEndpoint` (`address` for in-sandbox `execd` or `data_plane` for direct node gRPC), keeping command and file traffic off the control plane.
- **Health probing**: Every gRPC listener registers standard `grpc.health.v1`.

### Package Layout

```text
p3b/
├── api/proto/v1/sandbox.proto   # Single source of truth for Go & Python gRPC contracts
├── api/v1/                      # Generated Go protobuf & gRPC stubs
├── cmd/sandboxd/                # Thin CLI entrypoint (-config, -preflight)
├── internal/
│   ├── backend/                 # Runtime adapters (dockerbackend, opensandbox, agentenv)
│   ├── cgroup/                  # Linux cgroup v1/v2 subtree & limit management
│   ├── config/                  # Deployment JSON schema, loader, and defaults
│   ├── control/                 # Cluster control plane, quota, placement orchestration
│   ├── daemon/                  # Process lifecycle, role wiring, background loops
│   ├── monitor/                 # Fleet liveness & node report store
│   ├── node/                    # Node admission gate, footprint estimator, lifecycle sweeper
│   ├── nodeagent/               # Node service & elastic memory/CPU controller
│   ├── pbconv/                  # Protobuf <-> domain converters & structured gRPC error details
│   ├── placement/               # Capability filtering, locality ranking, reservation tracking
│   ├── pressure/                # Cgroup CPU/memory pressure sampler
│   ├── provision/               # External backend HTTP preflight probes
│   ├── quota/                   # Fair-share class quota ledger
│   ├── timing/                  # Derived heartbeat, TTL, and sweep timing contract
│   └── transport/               # Tuned HTTP/2 gRPC servers & multiplexed node clients
└── sdk/p3b/                     # Async grpc.aio Python SDK
```

## Quick Start

### Build and install

```bash
cd p3b
make build
make sdk-install
make sdk-check
```

Create one `SandboxHandle` per execution. The last consumer must call
`terminate()`. Concurrent handles on one event loop
and endpoint share a connection and owner heartbeat. Each handle releases
its own sandbox. The last one closes the connection.

```python
from p3b import SandboxHandle, SandboxSpec, Source


async def run_task(endpoint: str, image: str):
    spec = SandboxSpec(source=Source.image(image))
    handle = await SandboxHandle.create(spec, endpoint=endpoint)
    try:
        return await handle.exec("pwd", timeout_s=30)
    finally:
        await handle.terminate()
```

`SandboxHandle.create` sets `metadata["owner_id"]` on a copy of the request.
Repeated `terminate()` calls wait for the same release. A `SandboxRef` only
identifies a sandbox and carries no connection or lease.

For a handoff, send the handle only to a trusted worker that can reach the
service and data plane. It can contain agent credentials. Clients and
heartbeat tasks stay local. The receiver should call `await handle.status()`
before acknowledging or queueing the request so its local connection renews
the lease. The sender can then drop its copy without terminating the sandbox.

Use `SandboxClient` directly for explicit ownership, bulk operations or fleet
queries. Renew an explicit owner on the service cadence. Terminate each
handle before calling `await client.close()` on the client you created.

### Run

```bash
# Single-process development mode (control + node over one gRPC socket)
make preflight CONFIG=example.json
make run-combined

# Split cluster deployment (node agents + control plane)
make run-node NODE_CONFIG=example_node.json
make run-node NODE_CONFIG=example_node_b.json
make run CONFIG=example_control.json
```

### Run a guest with QEMU or Android Emulator

Use a dedicated Linux Docker node with KVM and a private container network.
List the exact trusted runtime images in the Docker backend configuration.
Pin the images by digest on shared deployments. Use identical lists on nodes
in the same pool. Run the node preflight before serving traffic.

```json
{
  "type": "docker",
  "mode": "direct",
  "kvm_images": ["psrl/osworld:local", "psrl/osworld2:local", "psrl/androidworld:local"]
}
```

For split deployments, set `kvm_images` on the control plane's Docker
backend and on eligible nodes. Configure `mount_allowlist` on both when
requesting host mounts. The control plane checks the backend declaration
before placement. Nodes enforce their own image and mount lists at create
time. Only execution nodes need the device and files.

Request `required_features=frozenset({Feature.KVM})` on the SDK
`SandboxSpec`. Include `Feature.HOST_MOUNT` and configure `mount_allowlist`
when the guest needs a read-only base disk. The runtime image starts its
own hypervisor and keeps the guest writable layer inside the sandbox.
Each matching request gets a fresh container with read and write access to
the KVM device. The default device policy remains unchanged for other requests.

### Regenerate gRPC stubs

Requires `protoc`, `protoc-gen-go`, `protoc-gen-go-grpc`, and Python `grpcio-tools`:

```bash
make proto
```

## Verification

```bash
make fmt vet test-race
pytest tests/sandbox/test_client_failures.py
```
