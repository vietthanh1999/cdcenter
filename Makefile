.DEFAULT_GOAL := check

.PHONY: docs-check build test race fmt fmt-check vet check dev-up dev-check dev-down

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

check: fmt-check vet test build
	go mod tidy -diff

dev-up:
	docker compose up -d --wait

dev-check: dev-up
	./dev/scripts/check-outbox.sh

dev-down:
	docker compose down

docs-check:
	go test -count=1 ./tests/docs
