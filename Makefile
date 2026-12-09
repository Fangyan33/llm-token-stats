GOCACHE ?= /tmp/metering-go-cache
GOMODCACHE ?= /tmp/metering-mod
GOPATH ?= /tmp/metering-go
export GOCACHE GOMODCACHE GOPATH
PROTOC ?= protoc
PACKAGE_DIR ?= dist/package
RATE_LIMITER_DIR := components/rate-limiter
RATE_LIMITER_E2E_IMAGE = llm-token-stats-counter-service:$(shell python3 scripts/image_tag.py)-e2e
.PHONY: build wasm wasm-observer wasm-limiter test k8s-test-rate-limiter generate local-infra-up local-up k8s-test-build k8s-test k8s-clean manifest package summary-test local-summary capacity-build capacity-test collection-regression collection-fault-test
build:
	mkdir -p dist
	CGO_ENABLED=0 go build -trimpath -o dist/observer ./cmd/observer
	CGO_ENABLED=0 go build -trimpath -o dist/consumer ./cmd/consumer
	CGO_ENABLED=0 go build -trimpath -o dist/usage-worker ./cmd/usage-worker
	CGO_ENABLED=0 go build -trimpath -o dist/fixture ./tests/integration/fixture
	$(MAKE) -C $(RATE_LIMITER_DIR) counter-service VERSION=local OUTPUT_DIR="$(CURDIR)/dist"
wasm: wasm-observer wasm-limiter
wasm-observer:
	mkdir -p dist
	cd plugins/gateway-observer && tinygo build -target=wasi -buildmode=wasi-legacy -scheduler=none -o ../../dist/gateway-observer-v1.wasm .
	python3 scripts/check_wasm_abi.py dist/gateway-observer-v1.wasm
	cd third_party/proxy-wasm-go-sdk && go test -tags=wasmhosttest -run '^TestHostBufferOwnership$$' -count=1 ./proxywasm/internal
wasm-limiter:
	mkdir -p dist
	bash $(RATE_LIMITER_DIR)/build.sh "$(CURDIR)/dist"
	python3 scripts/check_wasm_abi.py dist/rate-limiter-plugin.wasm --rate-limiter
test:
	python3 scripts/validate_collection_contracts.py
	python3 -m unittest discover -s tests -p 'test_*.py'
	go test -race ./...
	cd plugins/gateway-observer && go test -race ./...
	cd $(RATE_LIMITER_DIR) && go test -race ./rate-limiter/... ./shared/...
	cd $(RATE_LIMITER_DIR) && python3 -m unittest discover -s scripts -p 'test_*.py'
generate:
	$(PROTOC) --go_out=. --go_opt=module=github.com/Fangyan33/llm-token-stats --go-grpc_out=. --go-grpc_opt=module=github.com/Fangyan33/llm-token-stats api/observation/v1/observation.proto
local-up:
	python3 scripts/local_collection.py up $(LOCAL_COLLECTION_ARGS)
local-infra-up:
	python3 scripts/local_collection.py infra-up $(LOCAL_COLLECTION_ARGS)
summary-test:
	go test -tags=integration -count=1 -v ./internal/summaryworker
local-summary: build
	./dist/usage-worker --config configs/usage-worker.local.json --once
k8s-test-build:
	mkdir -p dist
	CGO_ENABLED=0 go test -tags=integration -c -o dist/integration.test ./tests/integration
k8s-test: build wasm k8s-test-build
	python3 scripts/k8s_collection.py test $(K8S_TEST_ARGS)
k8s-test-rate-limiter:
	$(MAKE) -C $(RATE_LIMITER_DIR) e2e-image VERSION="$(patsubst llm-token-stats-counter-service:%,%,$(RATE_LIMITER_E2E_IMAGE))" OUTPUT_DIR="$(CURDIR)/dist/rate-limiter-e2e"
	@for image in redis:8.6.1 python:3.10-slim; do docker image inspect "$$image" >/dev/null 2>&1 || docker pull "$$image" || exit; done
	kind load docker-image --name kind "$(RATE_LIMITER_E2E_IMAGE)" redis:8.6.1 python:3.10-slim
	cd $(RATE_LIMITER_DIR)/rate-limiter && GOWORK=off tinygo build -target=wasi -buildmode=wasi-legacy -scheduler=none -o "$(CURDIR)/dist/rate-limiter-e2e/fault.wasm" ../scripts/testdata/fault-wasm/main.go
	python3 $(RATE_LIMITER_DIR)/scripts/k8s_e2e.py --context kind-kind --image "$(RATE_LIMITER_E2E_IMAGE)" --artifacts "$(CURDIR)/dist/rate-limiter-e2e" --fault-wasm "$(CURDIR)/dist/rate-limiter-e2e/fault.wasm" $(RATE_LIMITER_E2E_ARGS)
k8s-clean:
	python3 scripts/cleanup_k8s_collection.py $(K8S_TEST_ARGS)
manifest:
	python3 scripts/collection_manifest.py
package: wasm
	python3 scripts/package_distribution.py --output "$(PACKAGE_DIR)" $(PACKAGE_ARGS)

capacity-build:
	mkdir -p dist
	CGO_ENABLED=0 go build -trimpath -o dist/collection-load ./tests/capacity
capacity-test: build wasm capacity-build
	python3 scripts/collection_capacity.py $(CAPACITY_ARGS)
collection-regression: build wasm capacity-build
	python3 scripts/collection_capacity.py --mode regression $(CAPACITY_ARGS)

collection-fault-test: build wasm capacity-build
	python3 scripts/collection_capacity.py --mode faults $(CAPACITY_ARGS)
