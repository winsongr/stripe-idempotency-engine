.PHONY: up down logs test bench lint build

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f api

test:
	go test ./tests/integration/ -v -timeout 120s

bench:
	go test -bench=. -benchtime=8s -cpu=1 ./bench/

lint:
	go vet ./...

build:
	go build ./cmd/server/
