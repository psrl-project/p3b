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

Use `open_sandbox` for one execution. Concurrent contexts on the same event
loop and endpoint share a connection and owner heartbeat. Each context
releases its own sandbox. The last one closes the connection.

```python
from p3b import SandboxSpec, Source, open_sandbox


async def run_task(endpoint: str, image: str):
    spec = SandboxSpec(source=Source.image(image))
    async with open_sandbox(spec, endpoint=endpoint) as sandbox:
        return await sandbox.exec("pwd", timeout_s=30)
```

The SDK sets `metadata["owner_id"]` for managed sandboxes. Use
`SandboxClient` directly for explicit ownership, bulk operations or fleet
queries. When using an explicit owner, renew it on the service cadence.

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
