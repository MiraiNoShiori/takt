.PHONY: fmt vet test race bench web-install web-build build clean verify

fmt:
	gofmt -w .

vet:
	go vet ./...

test:
	go test -count=1 ./...

race:
	go test -race -count=1 ./...

bench:
	go test -run '^$$' -bench 'Benchmark' -benchmem -count=3 ./internal/scheduler/...

web-install:
	cd web && npm install --no-audit --no-fund

web-build:
	cd web && npm run build

VERSION ?= 0.3.0

build: web-build
	go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o ../bin/takt ./cmd/takt

verify:
	sh scripts/verify.sh

clean:
	rm -f coverage.out
