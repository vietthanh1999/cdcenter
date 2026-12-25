.DEFAULT_GOAL := check

STATICCHECK_VERSION := v0.6.1

.PHONY: lint modules docs-check build test race fmt fmt-check vet check dev-up dev-check dev-down

build:
	go build -o bin/cdc ./cmd/cdc

test:
	go test -count=1 ./...

race:
	go test -race ./...

fmt:
	go fmt ./...

fmt-check:
	@files=$$(gofmt -l cmd internal tests) || exit 1; \
	if [ -n "$$files" ]; then echo "Run make fmt for:"; echo "$$files"; exit 1; fi

vet:
	go vet ./...

.PHONY: spec-check
spec-check:
	go test -count=1 ./tests/specs

lint: spec-check
	go test -count=1 ./tests/naming ./tests/architecture
	go run honnef.co/go/tools/cmd/staticcheck@$(STATICCHECK_VERSION) ./...

modules:
	go mod tidy -diff

check: fmt-check modules vet lint test build

dev-up:
	docker compose up -d --wait

dev-check: dev-up
	./dev/scripts/check-outbox.sh

dev-down:
	docker compose down

docs-check:
	go test -count=1 ./tests/docs

.PHONY: postgres-check
postgres-check:
	docker compose up -d --wait postgres
	@CDC_TEST_POSTGRES_DSN="postgres://cdc:local-only@127.0.0.1:$${CDC_POSTGRES_PORT:-15432}/commerce?sslmode=disable" \
		go test -count=1 -race -tags integration ./internal/source/postgres

.PHONY: capture-check
capture-check:
	go test -count=1 -race -tags integration ./tests/capture

.PHONY: kafka-check
kafka-check:
	docker compose up -d --wait kafka
	@CDC_TEST_KAFKA_BROKER="127.0.0.1:$${CDC_KAFKA_PORT:-29092}" \
		go test -count=1 -race -tags integration ./internal/sink/kafka

.PHONY: codegraph
codegraph:
	@if [ -d .codegraph ]; then codegraph sync .; else codegraph init .; fi
	codegraph status .

.PHONY: e2e-check
e2e-check:
	@set -eu; \
	export COMPOSE_PROJECT_NAME="cdconnector-e2e-$$$$" CDC_KAFKA_PORT="$${CDC_E2E_KAFKA_PORT:-39092}"; \
	trap 'docker compose down -v' EXIT; \
	docker compose up -d --wait kafka; \
	CDC_TEST_KAFKA_BROKER="127.0.0.1:$$CDC_KAFKA_PORT" go test -race -count=1 -tags 'integration e2e' -run '^TestOutboxDelivery$$' ./tests/capture

.PHONY: docker-check
docker-check:
	docker build -t $(or $(IMAGE),cdconnector:local) .
	./dev/scripts/check-image.sh $(or $(IMAGE),cdconnector:local)
