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

lint:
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
