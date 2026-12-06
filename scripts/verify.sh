#!/usr/bin/env sh
set -eu

echo "==> Checking gofmt"
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
  echo "Unformatted files:"
  echo "$unformatted"
  exit 1
fi

echo "==> Running go vet"
go vet ./...

echo "==> Running unit & integration tests with -race"
echo "    (Set TAKT_TEST_DATABASE_URL to enable PostgreSQL integration tests)"
CGO_ENABLED=1 go test -race -count=1 ./...

echo "==> Verifying Linux amd64 cross-compile"
GOOS=linux GOARCH=amd64 go build ./...

echo "==> All M1 checks passed"
