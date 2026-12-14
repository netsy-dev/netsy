# Netsy <https://netsy.dev>
# Copyright The Netsy Authors
# SPDX-License-Identifier: Apache-2.0

.DEFAULT_GOAL := help

BINDIR=bin

BINARY_NAME=netsy
MAIN_PKG=./cmd/netsy

BUILDVARS_PKG=github.com/netsy-dev/netsy/internal/buildvars

CURRENT := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Go tools are pinned in tools/go.mod, so their dependencies stay out of ours
GOTOOL := go tool -modfile=$(CURRENT)tools/go.mod
# Run overmind's binary directly, so signals such as make tail's kill reach it
OVERMIND = "$$($(GOTOOL) -n overmind)"

# Keep in step with the github/gh-actions-lock@verify/ version in ci.yaml
GH_ACTIONS_LOCK_VERSION := v0.5.1

# make chart validates the chart against the oldest Kubernetes it supports
# (kubeVersion in Chart.yaml) and the newest release. cert-manager resources
# use schemas from the CRDs catalog, pinned to a commit.
CHART_KUBE_VERSIONS := 1.26.0 1.37.0
CHART_CRD_SCHEMAS := https://raw.githubusercontent.com/datreeio/CRDs-catalog/b47880ea17febcd167ee477066b2dee882a5c37a/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json

# Build metadata; set any of these in the environment to override them (as CI releases do)
VERSION_TAG=$(shell if git diff --quiet && git diff --cached --quiet; then git describe --tags --exact-match 2>/dev/null; fi)
BUILD_VERSION ?= $(if $(VERSION_TAG),$(VERSION_TAG),dev)
BUILD_DATE ?= $(shell date -u '+%Y-%m-%dT%H:%M:%SZ')
COMMIT_HASH ?= $(shell git rev-parse HEAD)
COMMIT_DATE ?= $(shell TZ=UTC git log -1 --format=%cd --date=format-local:'%Y-%m-%dT%H:%M:%SZ')
COMMIT_BRANCH ?= $(shell git rev-parse --abbrev-ref HEAD)
BUILD_OUTPUT ?= $(BINDIR)/$(BINARY_NAME)

OCIMAGE ?= $(GOTOOL) ocimage
IMAGE ?= ghcr.io/netsy-dev/netsy:dev
IMAGE_FLAGS ?=

# Cross-compilation settings, defaulting OS/ARCH to the current platform
GOOS ?= $(shell go env GOOS)
GOARCH ?= $(shell go env GOARCH)
# CGO is required for SQLite. Linux builds link glibc dynamically; musl is not supported.
CGO_ENABLED=1
CC ?= cc
CXX ?= c++
ifeq ($(GOOS),linux)
	BUILD_TAGS=linux
else ifeq ($(GOOS),darwin)
	ifeq ($(GOARCH),amd64)
		BUILD_TAGS=darwin amd64
		CC=clang
		CXX=clang++
	else ifeq ($(GOARCH),arm64)
		BUILD_TAGS=darwin arm64
		CC=clang
		CXX=clang++
	endif
endif

# Number of dev instances
NETSY_COUNT ?= 1

.PHONY: help setup fmt lint precommit test e2e build proto chart clean start restart stop status tail attach image

help: ## Show available targets
	@echo "Usage: make <target>"
	@awk 'BEGIN {FS = ":.*?## "} /^##@/ {printf "\n\033[1m%s\033[0m\n", substr($$0, 5)} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

setup: ## Install pinned tools and git hooks
	@command -v go >/dev/null 2>&1 || { echo "go is required but not installed"; exit 1; }
	@command -v mise >/dev/null 2>&1 || { echo "mise is required but not installed (https://mise.jdx.dev)"; exit 1; }
	@mise install
	@mise exec -- gh actions-lock --version 2>/dev/null | grep -qx 'actions-lock version $(GH_ACTIONS_LOCK_VERSION)' || { \
		mise exec -- gh extension remove actions-lock >/dev/null 2>&1 || true; \
		mise exec -- gh extension install github/gh-actions-lock --pin $(GH_ACTIONS_LOCK_VERSION); \
	}
	@$(GOTOOL) golangci-lint version
	@cp scripts/git-hooks/pre-commit .git/hooks/pre-commit
	@cp scripts/git-hooks/commit-msg .git/hooks/commit-msg
	@chmod +x .git/hooks/pre-commit .git/hooks/commit-msg
	@echo "Tools and git hooks installed."

##@ Build & Test

fmt: ## Format Go source files
	@go fmt ./...

lint: ## Run golangci-lint, shellcheck, actionlint and zizmor
	@$(GOTOOL) golangci-lint run --timeout=5m
	@mise exec -- shellcheck scripts/*/*.sh scripts/git-hooks/*
	@mise exec -- $(GOTOOL) actionlint
	@# -qq hides zizmor's notes on offline mode and lockfile support. Strict
	@# collection fails on files it can't parse rather than warning.
	@mise exec -- zizmor -qq --strict-collection .github

precommit: ## Check formatting, go.mod, the actions lockfile and lint (read-only)
	@echo "Checking formatting..."
	@UNFORMATTED=$$(gofmt -l . 2>&1); \
	if [ -n "$$UNFORMATTED" ]; then \
		echo "The following files need formatting (run 'make fmt'):"; \
		echo "$$UNFORMATTED"; \
		exit 1; \
	fi
	@go mod tidy -diff
	@cd tools && go mod tidy -diff
	@mise exec -- gh actions-lock --verify-local >/dev/null
	@$(MAKE) --no-print-directory lint

test: ## Run tests with race detector
	go test -v -race -coverprofile=coverage.out ./...

e2e: build ## Run end-to-end tests on 1-node and 3-node clusters with SeaweedFS (RUN=regex to filter)
	NETSY_E2E=1 go test -count=1 -timeout 5m $(if $(V),-v) $(if $(RUN),-run '$(RUN)') ./test/e2e/

build: ## Build the netsy binary
	mkdir -p $(BINDIR) $(dir $(BUILD_OUTPUT))
	GOOS=$(GOOS) GOARCH=$(GOARCH) \
	CGO_ENABLED=$(CGO_ENABLED) CC=$(CC) CXX=$(CXX) \
	go build $(if $(BUILD_TAGS),-tags "$(BUILD_TAGS)") \
	    -o $(BUILD_OUTPUT) \
		-trimpath \
		-ldflags " \
		-X $(BUILDVARS_PKG).buildVersion=$(BUILD_VERSION) \
		-X $(BUILDVARS_PKG).buildDate=$(BUILD_DATE) \
		-X $(BUILDVARS_PKG).commitHash=$(COMMIT_HASH) \
		-X $(BUILDVARS_PKG).commitDate=$(COMMIT_DATE) \
		-X $(BUILDVARS_PKG).commitBranch=$(COMMIT_BRANCH) \
		" $(MAIN_PKG)
	printf "%s" "$(BUILD_VERSION)-$(COMMIT_HASH)" > $(BINDIR)/version.txt

proto: ## Generate Go files from protobuf definitions
	protoc -I=$(CURRENT) \
	       --plugin=protoc-gen-go=$$($(GOTOOL) -n protoc-gen-go) \
	       --plugin=protoc-gen-go-grpc=$$($(GOTOOL) -n protoc-gen-go-grpc) \
	       --go_out=$(CURRENT)internal \
	       --go_opt=paths=source_relative \
	       --go-grpc_out=$(CURRENT)internal \
	       --go-grpc_opt=paths=source_relative $(CURRENT)proto/*.proto

chart: ## Lint the Helm chart and validate its rendered resources
	@mise exec -- helm lint --strict deploy/helm
	@set -e; for values in "" test/helm/*-values.yaml; do \
		for version in $(CHART_KUBE_VERSIONS); do \
			echo "Validating chart with $${values:-default values} on Kubernetes $$version"; \
			mise exec -- helm template netsy deploy/helm --kube-version "$$version" $${values:+-f "$$values"} | \
				mise exec -- kubeconform -strict -summary -kubernetes-version "$$version" \
					-schema-location default -schema-location '$(CHART_CRD_SCHEMAS)'; \
		done; \
	done

clean: stop ## Force-stop dev environment and remove build artifacts and temp files
	rm -rf $(BINDIR) temp/ coverage.out

image: ## Package bin/linux_{amd64,arm64}/netsy as an OCI image (IMAGE=..., IMAGE_FLAGS="--push --sbom")
	$(OCIMAGE) build --file images/netsy/Containerfile --platform linux/amd64,linux/arm64 \
		$(foreach tag,$(IMAGE),--tag $(tag)) \
		--build-arg BUILD_VERSION=$(BUILD_VERSION) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		--build-arg COMMIT_HASH=$(COMMIT_HASH) \
		$(IMAGE_FLAGS) .

##@ Dev Environment
define archive-logs
	@if ls temp/logs/*.log 1>/dev/null 2>&1; then \
		archive="temp/logs/previous/$$(date +%Y%m%d-%H%M%S)"; \
		mkdir -p "$$archive"; \
		mv temp/logs/*.log "$$archive/"; \
		echo "Previous logs archived to $$archive"; \
	fi
endef

start: ## Start development environment (NETSY_COUNT=1 by default)
	@./scripts/dev/check-ports.sh $(NETSY_COUNT)
	@test -f temp/certs/ca.crt || ./scripts/dev/certs.sh $(NETSY_COUNT)
	@if [ "$(NETSY_COUNT)" -gt 1 ] || [ "$(NETSY_DEV_AIR)" = "0" ]; then $(MAKE) build; fi
	$(archive-logs)
	OVERMIND_FORMATION=s3=1,netsy=$(NETSY_COUNT) $(OVERMIND) start -D
	@echo "Development environment started. Use 'make tail' to view logs."

restart: ## Restart all Netsy instances (use after 'make build')
	$(archive-logs)
	@$(OVERMIND) restart netsy

stop: ## Force-stop development environment
	@$(OVERMIND) kill 2>/dev/null || $(OVERMIND) quit 2>/dev/null || true
	@rm -f .overmind.sock
	@echo "Development environment stopped."

status: ## Show status of dev processes and ports
	@./scripts/dev/check-ports.sh $(NETSY_COUNT)
	@echo ""
	@echo "Overmind processes:"
	@$(OVERMIND) ps 2>/dev/null || echo "  No overmind session running."

tail: ## Tail all dev log output (coloured by process)
	@bash -c '$(OVERMIND) echo > >(grep --line-buffered -v "^system | Echo #") & pid=$$!; trap "kill $$pid 2>/dev/null; exit 0" INT TERM; wait $$pid'

attach: ## Attach to overmind tmux session
	@$(OVERMIND) connect
