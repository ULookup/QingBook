SHELL := /bin/bash
.DEFAULT_GOAL := build
SERVICES := gateway auth user friend group message message-store message-writer conversation receipt push outbox-relay conversation-projector archive-worker space calendar assistant memory-worker config-center calendar-projector reminder-worker space-projector recommendation search search-indexer
.PHONY: proto proto-check test race build run vet coverage
proto proto-check:
	@bash scripts/proto.sh $@

test:
	go test ./...
coverage:
	go test -count=1 -coverpkg="$$(go list ./internal/... | grep -v '/proto$$' | paste -sd, -)" -coverprofile=coverage.out $$(go list -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}' ./...)
	go tool cover -func=coverage.out | tail -1
race:
	go test -race ./...
vet:
	go vet -tags='drill load observe' ./...
build:
	go build -o bin/ ./cmd/...
run:
	bash scripts/local.sh

TAG ?= dev
REGISTRY ?= qingbook
.PHONY: linux images stack replicas integration down
linux:
	CGO_ENABLED=0 GOOS=linux go build -p 4 -trimpath -ldflags="-s -w" -o bin/ $(addprefix ./cmd/,$(SERVICES))
	cp /etc/ssl/certs/ca-certificates.crt bin/ca-certificates.crt
images: linux
	@set -e; for name in $(SERVICES); do \
	  docker build --build-arg SERVICE=$$name --tag $(REGISTRY)/$$name:$(TAG) -f deploy/Dockerfile bin; \
	done
stack: images
	docker compose up -d --wait --wait-timeout 240
replicas: images
	docker compose -f compose.yaml -f compose.replicas.yaml up -d --wait --wait-timeout 240
	$(MAKE) integration
integration:
	QS_TEST_HTTP=http://127.0.0.1:18080 QS_TEST_HTTP2=http://127.0.0.1:18081 go test -count=1 -v ./tests
down:
	docker compose -f compose.yaml -f compose.observe.yaml -f compose.replicas.yaml down

.PHONY: drill observe trace
drill:
	QS_TEST_HTTP=http://127.0.0.1:18080 QS_TEST_HTTP2=http://127.0.0.1:18081 go test -tags=drill -run '^TestDrill' -timeout 8m -count=1 -v ./tests
observe:
	QS_OTLP_ENDPOINT=http://otel:4318/v1/traces docker compose -f compose.yaml -f compose.observe.yaml up -d --wait --wait-timeout 240
trace:
	QS_TEST_HTTP=http://127.0.0.1:18080 QS_TEST_HTTP2=http://127.0.0.1:18081 go test -tags=observe -count=1 -v -run '^TestObserve' ./tests
.PHONY: image
image:
	@test -n "$(SERVICE)" && echo "$(SERVICES)" | tr ' ' '\n' | grep -Fxq "$(SERVICE)"
	CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o bin/$(SERVICE) ./cmd/$(SERVICE)
	cp /etc/ssl/certs/ca-certificates.crt bin/ca-certificates.crt
	docker build --build-arg SERVICE=$(SERVICE) --tag $(REGISTRY)/$(SERVICE):$(TAG) -f deploy/Dockerfile bin

.PHONY: check chart observe-check compose-check
check: vet race compose-check
	go mod verify
compose-check:
	python3 -B -m unittest discover -s deploy/vm
	docker compose -f compose.yaml config -q
	docker compose -f compose.yaml -f compose.observe.yaml -f compose.replicas.yaml config -q
	bash scripts/async-stack.sh config
	QS_ASYNC_REPLICAS=1 QS_ASYNC_ISOLATED=1 bash scripts/async-stack.sh config
	docker compose -f compose.local.yaml config -q
	@export QS_MEMORY_QDRANT_READ_KEY=placeholder-read-only QS_MEMORY_QDRANT_WRITE_KEY=placeholder-indexer \
	  QS_MEMORY_ENCODER_KEY=placeholder-encoder QS_MEMORY_ENCODER_MODEL_DIR="$(CURDIR)"; \
	  docker compose -f compose.yaml -f compose.memory.yaml config -q && \
	  docker compose -f compose.yaml -f compose.replicas.yaml -f compose.memory.yaml -f compose.memory-replicas.yaml config -q
	docker compose -f compose.yaml -f compose.search.yaml -f compose.observe.yaml -f compose.search-observe.yaml config -q
chart:
	helm lint deploy/chart
	helm template qingbook deploy/chart --namespace qingshu --set search.enabled=false >/dev/null
	helm template qingbook deploy/chart --namespace qingshu --set memory.enabled=true,memory.qdrantURL=https://memory-index:6333,memory.encoderURL=https://memory-encoder:8443 >/dev/null
	helm template qingbook deploy/chart --namespace qingshu --set canary.enabled=true,scaling.customMetrics=true >/dev/null
	helm template qingbook deploy/chart --namespace qingshu --set asyncWrites.enabled=true,messageStorage.sharded=true,messageStorage.tables=4,messageStorage.monitorReplicas=true >/dev/null
	go test -count=1 -run '^TestChart' -v ./tests
observe-check:
	docker run --rm --network none --entrypoint /bin/promtool \
	  -v "$(CURDIR)/deploy/observe/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
	  -v "$(CURDIR)/deploy/observe/alerts.yml:/etc/prometheus/alerts.yml:ro" \
	  -v "$(CURDIR)/deploy/observe/search-targets.yml:/etc/prometheus/targets/search.yml:ro" \
	  -v "$(CURDIR)/deploy/observe/writer-targets.yml:/etc/prometheus/targets/writer.yml:ro" \
	  -v "$(CURDIR)/deploy/observe/replica-targets.yml:/etc/prometheus/targets/replicas.yml:ro" \
	  prom/prometheus:v3.1.0 check config /etc/prometheus/prometheus.yml
	docker run --rm --network none --entrypoint /bin/promtool \
	  -v "$(CURDIR)/deploy/observe:/rules:ro" -w /rules prom/prometheus:v3.1.0 test rules alerts.test.yml

.PHONY: load full-group
load:
	QS_TEST_HTTP=http://127.0.0.1:18080 QS_TEST_HTTP2=http://127.0.0.1:18081 go test -tags=load -count=1 -run '^TestLoad' -v ./tests
full-group:
	QS_TEST_HTTP=http://127.0.0.1:18080 QS_TEST_HTTP2=http://127.0.0.1:18081 QS_LOAD_READERS=1999 QS_LOAD_ROUNDS=2 go test -tags=load -count=1 -timeout 30m -v -run '^TestLoadFanout$$' ./tests

.PHONY: async-stack async-down async-test async-trace async-load async-rate async-overview async-burst async-drill test-replication test-write-queue
async-stack: images
	bash scripts/async-stack.sh up
async-down async-test async-trace async-load async-rate async-overview async-burst async-drill:
	bash scripts/async-stack.sh $(@:async-%=%)
test-replication:
	bash deploy/mysql/test-replication.sh
test-write-queue:
	bash scripts/test-write-queue.sh

.PHONY: test-auth-redis test-summary-mysql test-elasticsearch test-cluster
test-elasticsearch:
	bash scripts/test-storage.sh elasticsearch
test-auth-redis:
	bash scripts/test-storage.sh redis
test-summary-mysql:
	bash scripts/test-storage.sh mysql
test-cluster:
	python3 scripts/test-cluster.py $(SERVICES)
