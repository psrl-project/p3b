# sandboxd: proto generation, build, install, and test targets.

GO       ?= go
PROTOC   ?= protoc
PYTHON   ?= python3
PIP      ?= $(PYTHON) -m pip
PREFIX   ?= /usr/local
DESTDIR  ?=
BINDIR    = $(DESTDIR)$(PREFIX)/bin

BINARY        = bin/sandboxd
SDK_PB_DIR    = sdk/p3b/_pb
CONFIG       ?= example_control.json
NODE_CONFIG  ?= example_node.json
CLUSTER_NODES ?= example_node.json example_node_b.json
LOGDIR       ?= bin/logs
LDFLAGS      ?= -s -w

.PHONY: all proto build install uninstall preflight preflight-node run run-node run-combined \
        sdk-install sdk-check test test-race bench vet fmt clean help

all: build

help:
	@echo "Code generation:"
	@echo "  proto          regenerate Go and Python gRPC stubs from api/proto/v1/sandbox.proto"
	@echo ""
	@echo "Service:"
	@echo "  build          compile $(BINARY)"
	@echo "  install        install $(BINARY) to $(PREFIX)/bin"
	@echo "  uninstall      remove $(BINDIR)/sandboxd"
	@echo "  preflight      validate CONFIG=$(CONFIG) and exit"
	@echo "  preflight-node validate NODE_CONFIG=$(NODE_CONFIG) and exit"
	@echo "  run            build and run control plane ($(CONFIG))"
	@echo "  run-node       build and run node agent ($(NODE_CONFIG))"
	@echo "  run-combined   build and run single-process dev mode (example.json)"
	@echo ""
	@echo "Python SDK:"
	@echo "  sdk-install    pip install -e sdk"
	@echo "  sdk-check      verify the p3b Python SDK installation"
	@echo ""
	@echo "Verification:"
	@echo "  test           run unit tests (no Docker daemon required)"
	@echo "  test-race      run unit tests with Go race detector"
	@echo "  bench          run elastic allocator benchmarks"
	@echo "  vet fmt        run go vet and gofmt check"
	@echo "  clean          remove build outputs"

proto:
	$(PROTOC) -I api/proto/v1 \
		--go_out=api/v1 --go_opt=paths=source_relative \
		--go-grpc_out=api/v1 --go-grpc_opt=paths=source_relative \
		api/proto/v1/sandbox.proto
	$(PYTHON) -m grpc_tools.protoc -I api/proto/v1 \
		--python_out=$(SDK_PB_DIR) \
		--grpc_python_out=$(SDK_PB_DIR) \
		api/proto/v1/sandbox.proto
	$(PYTHON) -c 'for p in ("$(SDK_PB_DIR)/sandbox_pb2.py","$(SDK_PB_DIR)/sandbox_pb2_grpc.py"): s=open(p).read().replace("import sandbox_pb2 as sandbox__pb2","from . import sandbox_pb2 as sandbox__pb2"); open(p,"w").write("# ruff: noqa\n# fmt: off\n"+s)'

build:
	$(GO) build -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/sandboxd

install: build
	install -D -m 0755 $(BINARY) $(BINDIR)/sandboxd

uninstall:
	rm -f $(BINDIR)/sandboxd

preflight: build
	./$(BINARY) -preflight -config $(CONFIG)

preflight-node: build
	./$(BINARY) -preflight -config $(NODE_CONFIG)

run: build
	./$(BINARY) -config $(CONFIG)

run-node: build
	./$(BINARY) -config $(NODE_CONFIG)

run-combined: build
	./$(BINARY) -config example.json

sdk-install:
	$(PIP) install --no-build-isolation -e sdk

sdk-check:
	$(PYTHON) -c "from importlib.metadata import version; from p3b import SandboxClient; SandboxClient(); print('p3b', version('p3b'))"

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

bench:
	$(GO) test -run='^$$' -bench=. -benchmem ./internal/nodeagent

vet:
	$(GO) vet ./...

fmt:
	@unformatted=$$(gofmt -l cmd internal); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted files:"; echo "$$unformatted"; exit 1; \
	fi

clean:
	rm -rf bin
