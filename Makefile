DOCKER ?= PATH="/Applications/Docker.app/Contents/Resources/bin:$$PATH" docker

.PHONY: build test test-integration up down logs loadtest demo

build:
	go build ./...

test:
	go test -v ./pkg/... ./internal/...

test-integration:
	$(DOCKER) compose up -d postgres redis
	RUN_INTEGRATION=1 go test -v -count=1 ./tests/integration/...

up:
	$(DOCKER) compose up -d --build

down:
	$(DOCKER) compose down -v

logs:
	$(DOCKER) compose logs -f api worker-1 worker-2

loadtest:
	go run ./cmd/loadtest -customers 10 -events 500 -concurrency 25

demo:
	bash ./scripts/demo.sh
