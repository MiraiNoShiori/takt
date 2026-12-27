.PHONY: fmt vet test race bench web-install web-build web-test build clean verify

fmt:
	gofmt -w .

vet:
	go vet ./...

test:
	go test -count=1 ./...
	node --test web/tests/console.test.mjs

race:
	go test -race -count=1 ./...

bench:
	go test -run '^$$' -bench 'Benchmark' -benchmem -count=3 ./internal/scheduler/... ./internal/transport/... ./internal/repository/...

web-install:
	cd web && npm install --no-audit --no-fund

web-build:
	cd web && npm run build

web-test:
	node --test web/tests/console.test.mjs

VERSION ?= 0.4.0

build: web-build
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o ../bin/takt ./cmd/takt

verify:
	sh scripts/verify.sh

clean:
	rm -f coverage.out
