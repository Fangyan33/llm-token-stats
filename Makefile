GOCACHE ?= /tmp/metering-go-cache
GOMODCACHE ?= /tmp/metering-mod
GOPATH ?= /tmp/metering-go
export GOCACHE GOMODCACHE GOPATH
PROTOC ?= protoc
PACKAGE_DIR ?= dist/package
DEPLOY_MODE ?= envoy
ARCH ?= amd64
OUTPUT_DIR ?= $(CURDIR)/dist
.PHONY: build-rate-limiter counter-service test-rate-limiter
RATE_LIMITER_E2E_IMAGE = llm-token-stats-counter-service:$(shell python3 scripts/image_tag.py)-e2e
.PHONY: build wasm wasm-observer wasm-limiter wasm-auth test k8s-test-rate-limiter generate local-infra-up local-up k8s-test-build k8s-test k8s-clean manifest package summary-test local-summary capacity-build capacity-test collection-regression collection-fault-test
build:
	mkdir -p dist
	CGO_ENABLED=0 go build -trimpath -o dist/observer ./cmd/observer
	CGO_ENABLED=0 go build -trimpath -o dist/consumer ./cmd/consumer
	CGO_ENABLED=0 go build -trimpath -o dist/usage-worker ./cmd/usage-worker
	CGO_ENABLED=0 go build -trimpath -o dist/fixture ./tests/integration/fixture
	$(MAKE) counter-service
build-rate-limiter: counter-service wasm-limiter
counter-service:
	mkdir -p "$(OUTPUT_DIR)"
	CGO_ENABLED=0 GOOS=linux GOARCH="$(ARCH)" go build -trimpath $(COUNTER_SERVICE_BUILD_TAGS) -o "$(OUTPUT_DIR)/rate-limiter-counter-service" ./cmd/counter-service
.PHONY: auth-simulator
auth-simulator:
	mkdir -p "$(OUTPUT_DIR)"
	CGO_ENABLED=0 GOOS=linux GOARCH="$(ARCH)" go build -trimpath -o "$(OUTPUT_DIR)/auth-simulator" ./cmd/auth-simulator
wasm: wasm-observer wasm-limiter wasm-auth
wasm-observer:
	mkdir -p dist
	cd plugins/gateway-observer && tinygo build -target=wasi -buildmode=wasi-legacy -scheduler=none -o ../../dist/gateway-observer-v1.wasm .
	python3 scripts/check_wasm_abi.py dist/gateway-observer-v1.wasm
	cd third_party/proxy-wasm-go-sdk && go test -tags=wasmhosttest -run '^TestHostBufferOwnership$$' -count=1 ./proxywasm/internal
wasm-limiter:
	mkdir -p dist
	cd plugins/rate-limiter && tinygo build -target=wasi -buildmode=wasi-legacy -scheduler=none -o ../../dist/rate-limiter-plugin.wasm .
	python3 scripts/check_wasm_abi.py dist/rate-limiter-plugin.wasm --rate-limiter
wasm-auth:
	mkdir -p dist
	cd plugins/auth && tinygo build -target=wasi -buildmode=wasi-legacy -scheduler=none -o ../../dist/auth-plugin.wasm .
	python3 scripts/check_wasm_abi.py dist/auth-plugin.wasm --auth
.PHONY: test-standalone-auth
test-standalone-auth: wasm auth-simulator
	helm lint --strict helm/standalone-common --set doris.dsn=synthetic
	helm lint --strict helm/standalone-envoy --set service_id=svc,provider_id=provider,provider_name=platform
	python3 -m unittest discover -s helm/standalone-envoy/tests
	python3 scripts/standalone_auth_test.py
test:
	cd plugins/auth && go test -race ./...
	python3 scripts/validate_collection_contracts.py
	python3 -m unittest discover -s tests -p 'test_*.py'
	go test -race ./...
	cd plugins/gateway-observer && go test -race ./...
	cd plugins/rate-limiter && go test -race ./...
test-rate-limiter:
	go test -race ./cmd/counter-service ./cmd/render-rate-limiter-manifests ./internal/counterservice/...
	cd plugins/rate-limiter && go test -race ./...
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
k8s-test-rate-limiter: wasm-limiter
	$(MAKE) counter-service COUNTER_SERVICE_BUILD_TAGS=-tags=k8s_e2e_clock OUTPUT_DIR="$(CURDIR)/dist/rate-limiter-e2e"
	cp dist/rate-limiter-plugin.wasm dist/rate-limiter-e2e/
	docker build -f deploy/rate-limiter/Dockerfile.counter-service-artifacts -t "$(RATE_LIMITER_E2E_IMAGE)" dist/rate-limiter-e2e
	@for image in redis:8.6.1 python:3.10-slim; do docker image inspect "$$image" >/dev/null 2>&1 || docker pull "$$image" || exit; done
	@for image in "$(RATE_LIMITER_E2E_IMAGE)" redis:8.6.1 python:3.10-slim; do kind load docker-image --name kind "$$image" || exit; done
	cd plugins/rate-limiter && GOWORK=off tinygo build -target=wasi -buildmode=wasi-legacy -scheduler=none -o "$(CURDIR)/dist/rate-limiter-e2e/fault.wasm" ../../tests/rate-limiter/testdata/fault-wasm/main.go
	python3 scripts/k8s_rate_limiter.py --context kind-kind --image "$(RATE_LIMITER_E2E_IMAGE)" --artifacts "$(CURDIR)/dist/rate-limiter-e2e" --fault-wasm "$(CURDIR)/dist/rate-limiter-e2e/fault.wasm" $(RATE_LIMITER_E2E_ARGS)
k8s-clean:
	python3 scripts/cleanup_k8s_collection.py $(K8S_TEST_ARGS)
manifest:
	python3 scripts/collection_manifest.py
.PHONY: k8s-test-standalone
k8s-test-standalone:
	python3 -u scripts/k8s_standalone.py --package "$(PACKAGE_DIR)"

package: wasm
	python3 scripts/package_distribution.py --mode "$(DEPLOY_MODE)" --output "$(PACKAGE_DIR)" $(PACKAGE_ARGS)

capacity-build:
	mkdir -p dist
	CGO_ENABLED=0 go build -trimpath -o dist/collection-load ./tests/capacity
capacity-test: build wasm capacity-build
	python3 scripts/collection_capacity.py $(CAPACITY_ARGS)
collection-regression: build wasm capacity-build
	python3 scripts/collection_capacity.py --mode regression $(CAPACITY_ARGS)

collection-fault-test: build wasm capacity-build
	python3 scripts/collection_capacity.py --mode faults $(CAPACITY_ARGS)

.PHONY: smoke-test-standalone smoke-test-standalone-restore
smoke-test-standalone smoke-test-standalone-restore:
	@python3 -u scripts/smoke_standalone.py $(if $(filter smoke-test-standalone-restore,$@),--restore,)
