.PHONY: run build test bench cover

run:
	go run ./cmd/server

build:
	go build -o bin/server ./cmd/server

test:
	go test -race -count=1 ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./internal/...

cover:
	go test -coverprofile=cover.out ./... && go tool cover -func=cover.out | tail -1
