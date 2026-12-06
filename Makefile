# The build is `go build`; this file exists for the thing the project is about,
# which is getting one binary onto several different machines. Every target is
# a command you could type, and CI runs the same checks as `check`.

BIN     := chatagents
PKG     := ./cmd/chatagents
# The tag being built, for `chatagents -version`: set when the checkout is
# exactly on one, otherwise empty, since the Go toolchain stamps the revision
# regardless and repeating it says nothing. The release workflow passes it in.
VERSION ?= $(shell git describe --tags --exact-match 2>/dev/null)
LDFLAGS := -s -w -X chatagents/internal/chat.release=$(VERSION)

# The pure-Go sqlite driver is what makes these plain cross-compiles with
# CGO_ENABLED=0: no toolchain for the target, no libc to match.
PLATFORMS := linux/amd64 linux/arm64 darwin/arm64 darwin/amd64 windows/amd64
DIST      := dist

.PHONY: build check test race cross clean

build:
	go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN) $(PKG)

# What to run before committing. -race is not optional here: two real bugs in
# this codebase were concurrency faults.
check:
	@unformatted="$$(gofmt -l .)"; if [ -n "$$unformatted" ]; then \
		echo "files need gofmt:"; echo "$$unformatted"; exit 1; fi
	go vet ./...
	go test -race -count=1 ./...

test:
	go test ./...

race:
	go test -race -count=1 ./...

# One binary per platform in dist/, named so several can sit in one directory,
# plus a checksum file. Windows gets its .exe.
cross: $(addprefix $(DIST)/$(BIN)-,$(subst /,-,$(PLATFORMS)))
	cd $(DIST) && sha256sum $(BIN)-* > SHA256SUMS

$(DIST)/$(BIN)-%:
	@mkdir -p $(DIST)
	$(eval GOOS := $(word 1,$(subst -, ,$*)))
	$(eval GOARCH := $(word 2,$(subst -, ,$*)))
	CGO_ENABLED=0 GOOS=$(GOOS) GOARCH=$(GOARCH) go build -trimpath -ldflags '$(LDFLAGS)' \
		-o $@$(if $(filter windows,$(GOOS)),.exe) $(PKG)

# Only what build and cross produce, spelled out.
clean:
	rm -f chatagents
	rm -rf dist
