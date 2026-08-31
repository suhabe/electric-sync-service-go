.PHONY: build test integration fmt vet check

build:
	go build ./cmd/electric-sync

test:
	go test ./...

integration: build
	@test -n "$$ELECTRIC_INTEGRATION_DATABASE_URL" || (echo "ELECTRIC_INTEGRATION_DATABASE_URL is required" >&2; exit 2)
	ELECTRIC_INTEGRATION_BINARY="$$(pwd)/electric-sync" go test -count=1 -v ./integration

fmt:
	gofmt -w $$(find . -name '*.go' -type f)

vet:
	go vet ./...

check: test vet build
