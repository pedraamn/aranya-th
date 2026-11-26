DEFAULT_IMG := docker.io/pedraamy/clusterview-operator:v0.1.0
IMG ?= $(DEFAULT_IMG)
PLATFORMS ?= linux/amd64,linux/arm64
NAMESPACE ?= clusterview-system

CONTROLLER_TOOLS_VERSION ?= v0.23.0
ENVTEST_K8S_VERSION ?= 1.37.x

LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
SETUP_ENVTEST ?= $(LOCALBIN)/setup-envtest

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

##@ Development

.PHONY: generate
generate: $(CONTROLLER_GEN) ## Generate deepcopy code, CRD and RBAC manifests
	$(CONTROLLER_GEN) object paths=./api/...
	$(CONTROLLER_GEN) crd paths=./api/... output:crd:artifacts:config=config/crd
	$(CONTROLLER_GEN) rbac:roleName=clusterview-manager paths=./internal/... output:rbac:artifacts:config=config/rbac

.PHONY: fmt
fmt: ## go fmt
	go fmt ./...

.PHONY: vet
vet: ## go vet
	go vet ./...

.PHONY: test
test: generate fmt vet $(SETUP_ENVTEST) ## Run unit + envtest controller tests
	KUBEBUILDER_ASSETS="$$($(SETUP_ENVTEST) use $(ENVTEST_K8S_VERSION) --bin-dir $(LOCALBIN) -p path)" \
		go test ./... -race -coverprofile cover.out

.PHONY: build
build: generate fmt vet ## Build the operator binary
	go build -o bin/manager ./cmd

.PHONY: run
run: generate install ## Run the operator locally against $$KUBECONFIG (UI on :8090)
	go run ./cmd --leader-elect=false

##@ Container

.PHONY: docker-build
docker-build: ## Build the image for the local platform
	docker build -t $(IMG) .

.PHONY: docker-push
docker-push: ## Build and push a multi-arch image (amd64 + arm64)
	docker buildx build --platform $(PLATFORMS) -t $(IMG) --push .

##@ Deployment

.PHONY: install
install: generate ## Install the CRD into the cluster in $$KUBECONFIG
	kubectl apply --server-side -k config/crd

.PHONY: uninstall
uninstall: ## Remove the CRD (and every ClusterView)
	kubectl delete --ignore-not-found -k config/crd

.PHONY: deploy
deploy: ## Deploy CRD, RBAC, operator, LoadBalancer service and sample ClusterViews
	kubectl apply --server-side -k config/crd
	kubectl wait --for=condition=Established crd/clusterviews.observability.aranya.tech --timeout=60s
	kubectl kustomize config/default | sed 's|image: $(DEFAULT_IMG)$$|image: $(IMG)|' | kubectl apply --server-side -f -
	kubectl apply --server-side -k config/samples
	kubectl -n $(NAMESPACE) rollout status deploy/clusterview-operator --timeout=180s

.PHONY: demo
demo: ## Deploy optional demo workloads (namespace "demo")
	kubectl apply --server-side -k config/demo

.PHONY: undeploy
undeploy: ## Remove everything created by deploy and demo
	-kubectl delete --ignore-not-found -k config/demo
	-kubectl delete --ignore-not-found -k config/samples
	kubectl delete --ignore-not-found -k config/default

.PHONY: url
url: ## Print the public URL of the UI
	@echo "http://$$(kubectl -n $(NAMESPACE) get svc clusterview-ui -o jsonpath='{.status.loadBalancer.ingress[0].ip}')"

##@ Tools

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

$(CONTROLLER_GEN): | $(LOCALBIN)
	GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION)

$(SETUP_ENVTEST): | $(LOCALBIN)
	GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest
