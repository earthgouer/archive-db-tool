BIN     := archive
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILT   := $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.built=$(BUILT)
BUILD   := CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)"

.PHONY: build linux-amd64 linux-arm64 test verify vendor clean

build:            ## 本机
	$(BUILD) -o $(BIN) .
linux-amd64:      ## 主交付目标（麒麟 V10 / 通用 Linux）
	@mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(BUILD) -o dist/$(BIN)-linux-amd64 .
linux-arm64:
	@mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(BUILD) -o dist/$(BIN)-linux-arm64 .
test:
	go test ./... -count=1
verify:           ## 提交前必过
	@test -z "$$(gofmt -l .)" || (echo "需要 gofmt 的文件：" && gofmt -l . && exit 1)
	go vet ./...
	$(MAKE) test
vendor:
	go mod tidy && go mod vendor
clean:
	rm -rf dist $(BIN)
