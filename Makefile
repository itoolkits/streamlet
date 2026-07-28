GO ?= go
PKGS ?= ./...

.PHONY: all build vet test race lint fmt fmt-check tidy check clean

all: check

build:
	$(GO) build $(PKGS)

vet:
	$(GO) vet $(PKGS)

# Plain test mode is for a quick loop; `make race` is the one to run before a push.
test:
	$(GO) test -count=1 $(PKGS)

race:
	$(GO) test -race -count=1 $(PKGS)

lint:
	@command -v golangci-lint >/dev/null 2>&1 || { \
		echo "golangci-lint not found: go install github.com/golangci/golangci-lint/cmd/golangci-lint@v1.64.8"; \
		exit 1; \
	}
	golangci-lint run --timeout=5m

fmt:
	gofmt -w .

fmt-check:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt needed for:"; echo "$$unformatted"; exit 1; \
	fi

tidy:
	$(GO) mod tidy

check: fmt-check build vet race

clean:
	$(GO) clean -cache -testcache
