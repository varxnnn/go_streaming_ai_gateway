.PHONY: test vet fmt build build-demo demo docker

test:
	go test -race -v -cover ./...

vet:
	go vet ./...

fmt:
	gofmt -l .

build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/gateway ./cmd/gateway

build-demo:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/mockupstream ./cmd/mockupstream

demo:
	go run ./cmd/mockupstream & \
	MOCK_PID=$$!; \
	trap "kill $$MOCK_PID 2>/dev/null || true" EXIT; \
	sleep 1; \
	go run ./cmd/gateway -config config/routes.local-demo.json

docker:
	docker build -t go_streaming_ai_gateway:local .
