# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# VERSION defines the project version for the bundle.
# Update this value when you upgrade the version of your project.
# To re-generate a bundle for another specific version without changing the standard setup, you can:
# - use the VERSION as arg of the bundle target (e.g make bundle VERSION=0.0.2)
# - use environment variables to overwrite this value (e.g export VERSION=0.0.2)
VERSION ?= 0.0.0-dev

# CHANNELS define the bundle channels used in the bundle.
# Add a new line here if you would like to change its default config. (E.g CHANNELS = "candidate,fast,stable")
# To re-generate a bundle for other specific channels without changing the standard setup, you can:
# - use the CHANNELS as arg of the bundle target (e.g make bundle CHANNELS=candidate,fast,stable)
# - use environment variables to overwrite this value (e.g export CHANNELS="candidate,fast,stable")
ifneq ($(origin CHANNELS), undefined)
BUNDLE_CHANNELS := --channels=$(CHANNELS)
endif

# DEFAULT_CHANNEL defines the default channel used in the bundle.
# Add a new line here if you would like to change its default config. (E.g DEFAULT_CHANNEL = "stable")
# To re-generate a bundle for any other default channel without changing the default setup, you can:
# - use the DEFAULT_CHANNEL as arg of the bundle target (e.g make bundle DEFAULT_CHANNEL=stable)
# - use environment variables to overwrite this value (e.g export DEFAULT_CHANNEL="stable")
ifneq ($(origin DEFAULT_CHANNEL), undefined)
BUNDLE_DEFAULT_CHANNEL := --default-channel=$(DEFAULT_CHANNEL)
endif
BUNDLE_METADATA_OPTS ?= $(BUNDLE_CHANNELS) $(BUNDLE_DEFAULT_CHANNEL)

# IMAGE_TAG_BASE defines the docker.io namespace and part of the image name for remote images.
# This variable is used to construct full image tags for bundle and catalog images.
#
# For example, running 'make bundle-build bundle-push catalog-build catalog-push' will build and push both
# apache.org/superset-kubernetes-operator-bundle:$VERSION and apache.org/superset-kubernetes-operator-catalog:$VERSION.
IMAGE_TAG_BASE ?= ghcr.io/apache/superset-kubernetes-operator

# BUNDLE_IMG defines the image:tag used for the bundle.
# You can use it as an arg. (E.g make bundle-build BUNDLE_IMG=<some-registry>/<project-name-bundle>:<tag>)
BUNDLE_IMG ?= $(IMAGE_TAG_BASE)-bundle:v$(VERSION)

# BUNDLE_GEN_FLAGS are the flags passed to the operator-sdk generate bundle command
BUNDLE_GEN_FLAGS ?= -q --overwrite --version $(VERSION) $(BUNDLE_METADATA_OPTS)

# USE_IMAGE_DIGESTS defines if images are resolved via tags or digests
# You can enable this value if you would like to use SHA Based Digests
# To enable set flag to true
USE_IMAGE_DIGESTS ?= false
ifeq ($(USE_IMAGE_DIGESTS), true)
	BUNDLE_GEN_FLAGS += --use-image-digests
endif

# Set the Operator SDK version to use. By default, what is installed on the system is used.
# This is useful for CI or a project to utilize a specific version of the operator-sdk toolkit.
# renovate: datasource=github-releases depName=operator-framework/operator-sdk
OPERATOR_SDK_VERSION ?= v1.42.3
# Image URL to use all building/pushing image targets
IMG ?= ghcr.io/apache/superset-kubernetes-operator:latest

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ License

.PHONY: check-license
check-license: ## Check Apache license headers using Apache Rat.
	./scripts/check_license.sh

##@ Documentation

ZENSICAL ?= $(shell if [ -x venv/bin/zensical ]; then printf './venv/bin/zensical'; else printf 'zensical'; fi)
UV ?= uv

.PHONY: docs-lock
docs-lock: ## Regenerate hash-pinned Python dependencies for documentation.
	$(UV) pip compile --generate-hashes --python-version 3.13 docs-requirements.in -o docs-requirements.txt

.PHONY: docs-serve
docs-serve: ## Serve documentation locally with live reload.
	$(ZENSICAL) serve

.PHONY: docs-build
docs-build: ## Build the standalone documentation preview.
	$(ZENSICAL) build --strict

.PHONY: docs-build-ci
docs-build-ci: ## Assemble the root and versioned docs like CI; set DOCS_SERVE=true to serve.
	./scripts/build-docs-local.sh $(if $(filter true 1 yes,$(DOCS_SERVE)),--serve,)

.PHONY: docs-build-versioned
docs-build-versioned: ## Assemble docs under a minor version path; set DOCS_VERSION=X.Y and DOCS_SERVE=true to serve.
	@test -n "$(DOCS_VERSION)" || { echo "Usage: make docs-build-versioned DOCS_VERSION=0.3" >&2; exit 2; }
	./scripts/build-docs-local.sh --version-path "$(DOCS_VERSION)" $(if $(filter true 1 yes,$(DOCS_SERVE)),--serve,)

.PHONY: docs-api
docs-api: crd-ref-docs ## Generate API reference documentation from Go types.
	$(CRD_REF_DOCS) --source-path=api/v1alpha1 --config=hack/api-ref-config.yaml --renderer=markdown --max-depth=15 --output-path=docs/reference/api-reference.md
	sed -f hack/fix-api-ref-links.sed docs/reference/api-reference.md | awk -f hack/collapse-description-br.awk > docs/reference/api-reference.md.tmp && mv docs/reference/api-reference.md.tmp docs/reference/api-reference.md

.PHONY: supported-versions
supported-versions: ## Regenerate the supported-Kubernetes-versions table in README.md and docs.
	./scripts/render-supported-versions.sh

.PHONY: make-commands
make-commands: ## Regenerate the make-commands tables in the contributing docs.
	./scripts/render-make-commands.sh

.PHONY: sync-supported-versions
sync-supported-versions: ## Sync .github/supported-k8s.json with the pinned kind release's node images.
	./scripts/sync-supported-versions.sh --write
	$(MAKE) supported-versions

.PHONY: verify-supported-versions
verify-supported-versions: ## Verify supported-k8s.json matches the pinned kind release and docs are up to date.
	./scripts/sync-supported-versions.sh --check
	$(MAKE) supported-versions
	@if [ -n "$$(git status --porcelain README.md docs/index.md docs/user-guide/installation.md docs/getting-started.md)" ]; then \
		echo "Supported-versions table is stale. Run 'make supported-versions' and commit."; \
		git diff README.md docs/index.md docs/user-guide/installation.md docs/getting-started.md; \
		exit 1; \
	fi

.PHONY: sync-helm-checksum
sync-helm-checksum: ## Sync the pinned Helm tarball SHA-256 in install-helm.sh with the published checksum for HELM_VERSION.
	./scripts/sync-helm-checksum.sh --write

.PHONY: verify-helm-checksum
verify-helm-checksum: ## Verify install-helm.sh pins the correct Helm tarball SHA-256 for its HELM_VERSION.
	./scripts/sync-helm-checksum.sh --check

.PHONY: sync-tool-checksums
sync-tool-checksums: ## Sync hack/tool-checksums.txt with the pinned binary tool checksums.
	./scripts/sync-tool-checksums.sh --write $(ARGS)

.PHONY: verify-tool-checksums
verify-tool-checksums: ## Verify hack/tool-checksums.txt matches the pinned binary tool releases.
	./scripts/sync-tool-checksums.sh --check $(ARGS)

##@ Helm

HELM_CHART_DIR ?= charts/superset-operator

.PHONY: helm-sync-crds
helm-sync-crds: ## Sync generated CRDs into the Helm chart.
	mkdir -p $(HELM_CHART_DIR)/crds
	cp config/crd/bases/*.yaml $(HELM_CHART_DIR)/crds/

.PHONY: helm-docs
helm-docs: helm-docs-tool ## Generate Helm chart README from values.yaml annotations.
	$(HELM_DOCS) --chart-search-root=charts

.PHONY: helm
helm: manifests helm-sync-crds ## Sync CRDs into Helm chart and package it. The chart `appVersion` is derived from VERSION at package time.
	helm package $(HELM_CHART_DIR) --app-version $(VERSION)

.PHONY: helm-lint
helm-lint: helm-sync-crds ## Lint the Helm chart (syncs CRDs first).
	helm lint $(HELM_CHART_DIR)

.PHONY: helm-test
helm-test: ## Run the Helm chart unit tests (requires the helm-unittest plugin; see scripts/install-helm-unittest.sh).
	helm unittest $(HELM_CHART_DIR)

.PHONY: helm-values-covered
helm-values-covered: ## Verify every values.yaml knob is exercised by the comprehensive chart test.
	CHART_DIR=$(HELM_CHART_DIR) ./scripts/check-chart-values-covered.sh

##@ Development

.PHONY: codegen
codegen: manifests generate helm-sync-crds helm-docs docs-api supported-versions make-commands ## Regenerate all generated artifacts (CRDs, DeepCopy, Helm CRDs, chart README, API docs, supported-versions table, make-commands tables).

.PHONY: clean
clean: ## Remove build artifacts, downloaded tools, and test cache.
	chmod -R u+w $(LOCALBIN) 2>/dev/null || true
	rm -rf $(LOCALBIN) dist cover.out cover_ut.out Dockerfile.cross
	go clean -cache -testcache

.PHONY: manifests
manifests: controller-gen ## Generate ClusterRole and CustomResourceDefinition objects.
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd:maxDescLen=0 paths="./..." output:crd:artifacts:config=config/crd/bases

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: test
test: test-unit test-integration test-e2e ## Run all tests (unit + integration + e2e).

.PHONY: test-unit
test-unit: manifests generate fmt vet ## Run unit tests (no envtest or cluster required).
	go test $$(go list ./... | grep -v /e2e) -coverprofile cover_ut.out

.PHONY: test-integration
test-integration: manifests generate fmt vet setup-envtest ## Run integration tests (requires envtest).
	KUBEBUILDER_ASSETS="$(shell $(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" go test $$(go list ./... | grep -v /e2e) -tags integration -coverprofile cover.out

# Fuzz targets live in *_fuzz_test.go beside the code they exercise. `go test
# -fuzz` runs a single target per invocation, so we loop over them. FUZZTIME
# bounds each target (override for longer scheduled runs, e.g. FUZZTIME=5m).
# The f.Add(...) seed corpora also replay during the normal `make test-unit` run.
.PHONY: fuzz
fuzz: ## Run all fuzz targets for a bounded duration (FUZZTIME per target, default 30s).
	@FUZZTIME=$${FUZZTIME:-30s}; \
	set -e; \
	go test ./internal/config/     -run '^$$' -fuzz '^FuzzPyQuote$$'            -fuzztime $$FUZZTIME; \
	go test ./internal/config/     -run '^$$' -fuzz '^FuzzRenderConfig$$'       -fuzztime $$FUZZTIME; \
	go test ./internal/resolution/ -run '^$$' -fuzz '^FuzzMergeMaps$$'          -fuzztime $$FUZZTIME; \
	go test ./internal/controller/ -run '^$$' -fuzz '^FuzzRedactCredentials$$' -fuzztime $$FUZZTIME; \
	go test ./internal/controller/ -run '^$$' -fuzz '^FuzzSanitizeBackupLabel$$' -fuzztime $$FUZZTIME; \
	go test ./internal/controller/ -run '^$$' -fuzz '^FuzzParseBackupResult$$' -fuzztime $$FUZZTIME

# E2E tests live under test/e2e/ and assume Kind is pre-installed; the manager
# image is built and side-loaded into the cluster. CertManager is installed by
# default; skip with CERT_MANAGER_INSTALL_SKIP=true.
KIND_CLUSTER ?= superset-kubernetes-operator-test-e2e
# Derived from .github/supported-k8s.json (the canonical kindest/node pin,
# regenerated from the kind release notes by `make sync-supported-versions`).
KIND_NODE_IMAGE ?= $(shell jq -r '.supported[0].node_image' .github/supported-k8s.json)

.PHONY: setup-test-e2e
setup-test-e2e: ## Set up a Kind cluster for e2e tests if it does not exist
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@case "$$($(KIND) get clusters)" in \
		*"$(KIND_CLUSTER)"*) \
			echo "Kind cluster '$(KIND_CLUSTER)' already exists. Skipping creation." ;; \
		*) \
			echo "Creating Kind cluster '$(KIND_CLUSTER)'..."; \
			$(KIND) create cluster --name $(KIND_CLUSTER) --image $(KIND_NODE_IMAGE) ;; \
	esac

# go test aborts a package after 10 minutes by default, which the full e2e
# suite (including the backup specs against real databases) exceeds.
E2E_TIMEOUT ?= 45m

.PHONY: test-e2e
test-e2e: setup-test-e2e manifests generate fmt vet ## Run the e2e tests. Expected an isolated environment using Kind.
	KIND_CLUSTER=$(KIND_CLUSTER) go test ./test/e2e/ -v -ginkgo.v -timeout $(E2E_TIMEOUT)
	$(MAKE) cleanup-test-e2e

.PHONY: cleanup-test-e2e
cleanup-test-e2e: ## Tear down the Kind cluster used for e2e tests
	@$(KIND) delete cluster --name $(KIND_CLUSTER)

.PHONY: lint
lint: lint-go lint-md helm-lint ## Run all linters (Go, Markdown, Helm chart).

.PHONY: lint-fix
lint-fix: lint-go-fix lint-md-fix ## Auto-fix all linters that support it (Go, Markdown).

.PHONY: lint-go
lint-go: golangci-lint ## Run the Go linter (golangci-lint).
	$(GOLANGCI_LINT) fmt --diff || { echo "Go formatting differs from the diff above. Run 'make lint-go-fix' to apply it." >&2; exit 1; }
	$(GOLANGCI_LINT) run || { echo "Go lint failed. Run 'make lint-go-fix' to apply automatic fixes, then fix the remaining findings by hand as each message describes." >&2; exit 1; }

.PHONY: lint-go-fix
lint-go-fix: golangci-lint ## Run the Go linter and apply fixes.
	$(GOLANGCI_LINT) run --fix
	$(GOLANGCI_LINT) fmt

.PHONY: lint-go-config
lint-go-config: golangci-lint ## Verify the golangci-lint configuration.
	$(GOLANGCI_LINT) config verify

.PHONY: lint-md
lint-md: rumdl ## Lint Markdown files (check only).
	$(RUMDL) check . || { echo "Markdown lint failed. Run 'make lint-md-fix' to apply automatic fixes, then fix the remaining findings by hand." >&2; exit 1; }

.PHONY: lint-md-fix
lint-md-fix: rumdl ## Auto-fix Markdown formatting in place.
	$(RUMDL) check --fix .

.PHONY: hooks
hooks: ## Configure git to use .githooks/ for pre-commit hooks
	git config core.hooksPath .githooks

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host. Pass flags via ARGS, e.g. make run ARGS="--zap-log-level=2".
	go run ./cmd/main.go $(ARGS)

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && $(KUSTOMIZE) edit set image ghcr.io/apache/superset-kubernetes-operator=${IMG}
	$(KUSTOMIZE) build config/default > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	$(KUSTOMIZE) build config/crd | $(KUBECTL) apply --server-side -f -

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/crd | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && $(KUSTOMIZE) edit set image ghcr.io/apache/superset-kubernetes-operator=${IMG}
	$(KUSTOMIZE) build config/default | $(KUBECTL) apply --server-side -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/default | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint
CRD_REF_DOCS = $(LOCALBIN)/crd-ref-docs
GOVULNCHECK = $(LOCALBIN)/govulncheck
RUMDL ?= $(LOCALBIN)/rumdl
HELM_DOCS ?= $(LOCALBIN)/helm-docs

## Tool Versions
# renovate: datasource=go depName=sigs.k8s.io/kustomize/kustomize/v5
KUSTOMIZE_VERSION ?= v5.8.3
# renovate: datasource=go depName=sigs.k8s.io/controller-tools
CONTROLLER_TOOLS_VERSION ?= v0.23.0
# ENVTEST_VERSION pins setup-envtest to the exact tagged controller-runtime
# version resolved from go.mod (e.g. v0.24.1), rather than a mutable
# release-X.Y branch ref. This keeps the fetch immutable and sumdb-verified,
# bumped through reviewed Renovate go.mod updates like every other Go tool.
ENVTEST_VERSION ?= $(shell go list -m -f "{{ .Version }}" sigs.k8s.io/controller-runtime)
#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell go list -m -f "{{ .Version }}" k8s.io/api | awk -F'[v.]' '{printf "1.%d", $$3}')
# renovate: datasource=github-releases depName=golangci/golangci-lint
GOLANGCI_LINT_VERSION ?= v2.15.0
# renovate: datasource=go depName=github.com/elastic/crd-ref-docs
CRD_REF_DOCS_VERSION ?= v0.3.0
# renovate: datasource=go depName=golang.org/x/vuln
GOVULNCHECK_VERSION ?= v1.10.0
# renovate: datasource=github-releases depName=rvben/rumdl
RUMDL_VERSION ?= v0.3.0
# renovate: datasource=go depName=github.com/norwoodj/helm-docs
HELM_DOCS_VERSION ?= v1.15.1

.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	@[ -f "$(CONTROLLER_GEN)-$(CONTROLLER_TOOLS_VERSION)" ] || { \
	set -e ;\
	OS=$$(go env GOOS); ARCH=$$(go env GOARCH) ;\
	case "$$OS-$$ARCH" in \
	  linux-amd64|linux-arm64|darwin-amd64|darwin-arm64) PLATFORM=$$OS-$$ARCH ;; \
	  *) echo "unsupported platform $$OS-$$ARCH for controller-gen"; exit 1 ;; \
	esac ;\
	ASSET=controller-gen-$$PLATFORM ;\
	BASE=https://github.com/kubernetes-sigs/controller-tools/releases/download/$(CONTROLLER_TOOLS_VERSION) ;\
	echo "Downloading $$ASSET" ;\
	curl -fsSL -o "$(LOCALBIN)/$$ASSET" "$$BASE/$$ASSET" ;\
	./scripts/verify-tool-checksum.sh "$(LOCALBIN)/$$ASSET" "$(CONTROLLER_TOOLS_VERSION)/$$ASSET" ;\
	chmod +x "$(LOCALBIN)/$$ASSET" ;\
	mv "$(LOCALBIN)/$$ASSET" "$(CONTROLLER_GEN)-$(CONTROLLER_TOOLS_VERSION)" ;\
	} ;\
	ln -sf $(CONTROLLER_GEN)-$(CONTROLLER_TOOLS_VERSION) $(CONTROLLER_GEN)

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@$(ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	@[ -f "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION)" ] || { \
	set -e ;\
	OS=$$(go env GOOS); ARCH=$$(go env GOARCH) ;\
	case "$$OS-$$ARCH" in \
	  linux-amd64|linux-arm64|darwin-amd64|darwin-arm64) PLATFORM=$$OS-$$ARCH ;; \
	  *) echo "unsupported platform $$OS-$$ARCH for golangci-lint"; exit 1 ;; \
	esac ;\
	VERSION_NO_V=$$(printf '%s' "$(GOLANGCI_LINT_VERSION)" | sed 's/^v//') ;\
	TARBALL=golangci-lint-$$VERSION_NO_V-$$PLATFORM.tar.gz ;\
	BASE=https://github.com/golangci/golangci-lint/releases/download/$(GOLANGCI_LINT_VERSION) ;\
	echo "Downloading $$TARBALL" ;\
	curl -fsSL -o "$(LOCALBIN)/$$TARBALL" "$$BASE/$$TARBALL" ;\
	./scripts/verify-tool-checksum.sh "$(LOCALBIN)/$$TARBALL" "$(GOLANGCI_LINT_VERSION)/$$TARBALL" ;\
	tar -xzf "$(LOCALBIN)/$$TARBALL" -C "$(LOCALBIN)" ;\
	mv "$(LOCALBIN)/golangci-lint-$$VERSION_NO_V-$$PLATFORM/golangci-lint" "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION)" ;\
	rm -rf "$(LOCALBIN)/golangci-lint-$$VERSION_NO_V-$$PLATFORM" "$(LOCALBIN)/$$TARBALL" ;\
	} ;\
	ln -sf $(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION) $(GOLANGCI_LINT)

.PHONY: crd-ref-docs
crd-ref-docs: $(CRD_REF_DOCS) ## Download crd-ref-docs locally if necessary.
$(CRD_REF_DOCS): $(LOCALBIN)
	$(call go-install-tool,$(CRD_REF_DOCS),github.com/elastic/crd-ref-docs,$(CRD_REF_DOCS_VERSION))

.PHONY: govulncheck
govulncheck: $(GOVULNCHECK) ## Run govulncheck vulnerability scanner over all packages.
	$(GOVULNCHECK) ./...
$(GOVULNCHECK): $(LOCALBIN)
	$(call go-install-tool,$(GOVULNCHECK),golang.org/x/vuln/cmd/govulncheck,$(GOVULNCHECK_VERSION))

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f $(1) || true ;\
GOBIN=$(LOCALBIN) go install $${package} ;\
mv $(1) $(1)-$(3) ;\
} ;\
ln -sf $(1)-$(3) $(1)
endef

.PHONY: rumdl
rumdl: $(RUMDL) ## Download rumdl locally if necessary.
$(RUMDL): $(LOCALBIN)
	@[ -f "$(RUMDL)-$(RUMDL_VERSION)" ] || { \
	set -e ;\
	OS=$$(go env GOOS); ARCH=$$(go env GOARCH) ;\
	case "$$OS-$$ARCH" in \
	  linux-amd64)  TRIPLE=x86_64-unknown-linux-gnu ;; \
	  linux-arm64)  TRIPLE=aarch64-unknown-linux-gnu ;; \
	  darwin-amd64) TRIPLE=x86_64-apple-darwin ;; \
	  darwin-arm64) TRIPLE=aarch64-apple-darwin ;; \
	  *) echo "unsupported platform $$OS-$$ARCH for rumdl"; exit 1 ;; \
	esac ;\
	TARBALL=rumdl-$(RUMDL_VERSION)-$$TRIPLE.tar.gz ;\
	BASE=https://github.com/rvben/rumdl/releases/download/$(RUMDL_VERSION) ;\
	echo "Downloading $$TARBALL" ;\
	curl -fsSL -o "$(LOCALBIN)/$$TARBALL" "$$BASE/$$TARBALL" ;\
	./scripts/verify-tool-checksum.sh "$(LOCALBIN)/$$TARBALL" "$(RUMDL_VERSION)/$$TARBALL" ;\
	tar -xzf "$(LOCALBIN)/$$TARBALL" -C $(LOCALBIN) rumdl ;\
	mv $(LOCALBIN)/rumdl $(RUMDL)-$(RUMDL_VERSION) ;\
	rm -f "$(LOCALBIN)/$$TARBALL" ;\
	} ;\
	ln -sf $(RUMDL)-$(RUMDL_VERSION) $(RUMDL)

$(HELM_DOCS): $(LOCALBIN)
	$(call go-install-tool,$(HELM_DOCS),github.com/norwoodj/helm-docs/cmd/helm-docs,$(HELM_DOCS_VERSION))

.PHONY: helm-docs-tool
helm-docs-tool: $(HELM_DOCS)

.PHONY: operator-sdk
OPERATOR_SDK ?= $(LOCALBIN)/operator-sdk
operator-sdk: ## Download operator-sdk locally if necessary.
ifeq (,$(wildcard $(OPERATOR_SDK)))
ifeq (, $(shell which operator-sdk 2>/dev/null))
	@{ \
	set -e ;\
	mkdir -p $(dir $(OPERATOR_SDK)) ;\
	OS=$(shell go env GOOS) && ARCH=$(shell go env GOARCH) && \
	curl -sSLo $(OPERATOR_SDK).download https://github.com/operator-framework/operator-sdk/releases/download/$(OPERATOR_SDK_VERSION)/operator-sdk_$${OS}_$${ARCH} ;\
	./scripts/verify-tool-checksum.sh $(OPERATOR_SDK).download "$(OPERATOR_SDK_VERSION)/operator-sdk_$${OS}_$${ARCH}" ;\
	chmod +x $(OPERATOR_SDK).download ;\
	mv $(OPERATOR_SDK).download $(OPERATOR_SDK) ;\
	}
else
OPERATOR_SDK = $(shell which operator-sdk)
endif
endif

.PHONY: bundle
bundle: manifests kustomize operator-sdk ## Generate bundle manifests and metadata, then validate generated files.
	$(OPERATOR_SDK) generate kustomize manifests -q
	cd config/manager && $(KUSTOMIZE) edit set image ghcr.io/apache/superset-kubernetes-operator=$(IMG)
	$(KUSTOMIZE) build config/manifests | $(OPERATOR_SDK) generate bundle $(BUNDLE_GEN_FLAGS)
	$(OPERATOR_SDK) bundle validate ./bundle

.PHONY: bundle-build
bundle-build: ## Build the bundle image.
	$(CONTAINER_TOOL) build -f bundle.Dockerfile -t $(BUNDLE_IMG) .

.PHONY: bundle-push
bundle-push: ## Push the bundle image.
	$(MAKE) docker-push IMG=$(BUNDLE_IMG)

.PHONY: opm
OPM = $(LOCALBIN)/opm
# renovate: datasource=github-releases depName=operator-framework/operator-registry
OPM_VERSION ?= v1.74.0
opm: ## Download opm locally if necessary.
ifeq (,$(wildcard $(OPM)))
ifeq (,$(shell which opm 2>/dev/null))
	@{ \
	set -e ;\
	mkdir -p $(dir $(OPM)) ;\
	OS=$(shell go env GOOS) && ARCH=$(shell go env GOARCH) && \
	curl -sSLo $(OPM).download https://github.com/operator-framework/operator-registry/releases/download/$(OPM_VERSION)/$${OS}-$${ARCH}-opm ;\
	./scripts/verify-tool-checksum.sh $(OPM).download "$(OPM_VERSION)/$${OS}-$${ARCH}-opm" ;\
	chmod +x $(OPM).download ;\
	mv $(OPM).download $(OPM) ;\
	}
else
OPM = $(shell which opm)
endif
endif

# A comma-separated list of bundle images (e.g. make catalog-build BUNDLE_IMGS=example.com/operator-bundle:v0.1.0,example.com/operator-bundle:v0.2.0).
# These images MUST exist in a registry and be pull-able.
BUNDLE_IMGS ?= $(BUNDLE_IMG)

# The image tag given to the resulting catalog image (e.g. make catalog-build CATALOG_IMG=example.com/operator-catalog:v0.2.0).
CATALOG_IMG ?= $(IMAGE_TAG_BASE)-catalog:v$(VERSION)

# Set CATALOG_BASE_IMG to an existing catalog image tag to add $BUNDLE_IMGS to that image.
ifneq ($(origin CATALOG_BASE_IMG), undefined)
FROM_INDEX_OPT := --from-index $(CATALOG_BASE_IMG)
endif

# Build a catalog image by adding bundle images to an empty catalog using the operator package manager tool, 'opm'.
# This recipe invokes 'opm' in 'semver' bundle add mode. For more information on add modes, see:
# https://github.com/operator-framework/community-operators/blob/7f1438c/docs/packaging-operator.md#updating-your-existing-operator
.PHONY: catalog-build
catalog-build: opm ## Build a catalog image.
	$(OPM) index add --container-tool $(CONTAINER_TOOL) --mode semver --tag $(CATALOG_IMG) --bundles $(BUNDLE_IMGS) $(FROM_INDEX_OPT)

# Push the catalog image.
.PHONY: catalog-push
catalog-push: ## Push a catalog image.
	$(MAKE) docker-push IMG=$(CATALOG_IMG)
