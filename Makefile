.PHONY: db-up db-down run build test test-fault test-crash vet matrix demo-recovery loadtest loadtest-2n

db-up:
	docker compose up -d --wait

db-down:
	docker compose down

run:
	go run ./cmd/chatserver

build:
	go build -o bin/chatserver ./cmd/chatserver

vet:
	go vet ./...
	go vet -tags faultinject ./...

# Unit and integration tests against real Postgres (docker compose).
test:
	go test -race -count=1 ./...

# Crash-injection matrix (Task 5/6) and process-kill tests (Task 12).
test-fault:
	go test -race -count=1 -tags faultinject ./...

test-crash:
	go test -count=1 -tags faultinject -run Crash -v ./test/crash/

matrix:
	go test -count=1 -tags faultinject -run TestFaultMatrix -v ./internal/gateway/

demo-recovery:
	go run ./cmd/demorecovery

demo-%:
	go run ./cmd/demo $*

loadtest:
	go run ./cmd/loadgen -users 500 -duration 60s -db-pool 32

loadtest-2n:
	go run ./cmd/loadgen -users 500 -duration 60s -nodes 2 -db-pool 16
