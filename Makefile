.PHONY: help clean build verify test-build upload-test upload-prod install-test install-dev test lint format release-test version kind-up kind-down kind-build kind-deploy test-e2e e2e-up e2e-images test-e2e-chart e2e-down e2e

help: ## Show this help message
	@echo "Available commands:"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

clean: ## Clean build artifacts
	@echo "Cleaning build artifacts..."
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info
	rm -rf dagctl.egg-info
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	@echo "✓ Cleaned"

build: clean ## Build sdist and wheel
	python -m build
	@echo "  ✓ Built $$(ls dist)"

verify: ## Check the built distributions and their PyPI metadata
	@if [ ! -d "dist" ]; then echo "  ✗ No dist/ directory found. Run 'make build' first."; exit 1; fi
	twine check dist/*

test-build: build verify ## Build and verify for test PyPI
	@echo "Build verified and ready for test PyPI upload"
	@echo ""
	@echo "Next step:"
	@echo "  make upload-test"

upload-test: ## Upload to Test PyPI
	@echo "Uploading to Test PyPI..."
	@if [ ! -d "dist" ]; then echo "  ✗ No dist/ directory found. Run 'make build' first."; exit 1; fi
	@echo ""
	@echo "Ensure you have configured ~/.pypirc with your Test PyPI token"
	@echo "See PUBLISHING.md for details"
	@echo ""
	@read -p "Press Enter to continue with upload to Test PyPI or Ctrl+C to cancel..."
	twine upload --repository testpypi dist/*
	@echo ""
	@echo "✓ Uploaded to Test PyPI"
	@echo ""
	@echo "Test installation:"
	@echo "  pip install --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ dagctl"

upload-prod: ## Upload to production PyPI (use with caution)
	@echo "⚠️  WARNING: This will upload to PRODUCTION PyPI!"
	@echo ""
	@read -p "Are you sure? Type 'yes' to continue: " confirm; \
	if [ "$$confirm" != "yes" ]; then \
		echo "Upload cancelled."; \
		exit 1; \
	fi
	@echo ""
	@echo "Uploading to PyPI..."
	twine upload dist/*
	@echo ""
	@echo "✓ Uploaded to PyPI"
	@echo "  pip install dagctl"

install-test: ## Install from Test PyPI
	pip install --index-url https://test.pypi.org/simple/ --extra-index-url https://pypi.org/simple/ dagctl

install-dev: ## Install package in development mode
	pip install -e ".[dev]"

test: ## Run tests
	pytest tests/ -v --cov=dagctl --cov-report=term-missing

lint: ## Run linters
	ruff check src/dagctl/
	mypy src/dagctl/

format: ## Format code
	ruff format src/dagctl/
	ruff check --fix src/dagctl/

# ---------------------------------------------------------------------------
# Kind cluster (E2E testing)
# ---------------------------------------------------------------------------

KIND_CLUSTER ?= dagctl-test
KIND_IMAGE ?= dagctl-worker:test

kind-up: ## Create a kind cluster for E2E testing
	@echo "Creating kind cluster '$(KIND_CLUSTER)'..."
	kind create cluster --name $(KIND_CLUSTER)
	@echo "Applying K8s manifests..."
	kubectl --context kind-$(KIND_CLUSTER) apply -k k8s/
	@echo "Kind cluster ready."

kind-down: ## Delete the kind cluster
	kind delete cluster --name $(KIND_CLUSTER)

kind-build: ## Build and load the worker image into kind
	@echo "Building worker image..."
	docker build -t $(KIND_IMAGE) -f Dockerfile .
	@echo "Loading image into kind..."
	kind load docker-image $(KIND_IMAGE) --name $(KIND_CLUSTER)
	@echo "Image loaded."

kind-deploy: kind-build ## Build, load, and apply manifests
	kubectl --context kind-$(KIND_CLUSTER) apply -k k8s/

test-e2e: ## Run E2E tests (requires kind cluster)
	pytest tests/e2e/ -v -m e2e --timeout=300

# ---------------------------------------------------------------------------
# End-to-end: the Helm chart on a disposable kind cluster
# ---------------------------------------------------------------------------
# The cluster gets its own kubeconfig file, so these targets never read or
# change ~/.kube/config or its current context.

E2E_CLUSTER ?= dagctl-e2e
E2E_KUBECONFIG ?= $(CURDIR)/.e2e/kubeconfig
E2E_IMAGE ?= dagctl-e2e-project:e2e
E2E_IMAGE_V2 ?= dagctl-e2e-project:e2e-v2

e2e-up: ## Create a disposable kind cluster for the chart end-to-end test
	@mkdir -p $(dir $(E2E_KUBECONFIG))
	@if kind get clusters 2>/dev/null | grep -qx $(E2E_CLUSTER); then \
		echo "kind cluster '$(E2E_CLUSTER)' already exists"; \
	else \
		kind create cluster --name $(E2E_CLUSTER) --kubeconfig $(E2E_KUBECONFIG) --wait 120s; \
	fi

e2e-images: ## Build the base and test-project images and load them into the cluster
	docker build -t dagctl-base:e2e .
	docker build -t $(E2E_IMAGE) -f tests/e2e/Dockerfile.project tests/e2e
	docker build -t $(E2E_IMAGE_V2) --build-arg PROJECT_IMAGE=$(E2E_IMAGE) \
		-f tests/e2e/Dockerfile.project-v2 tests/e2e
	kind load docker-image $(E2E_IMAGE) $(E2E_IMAGE_V2) --name $(E2E_CLUSTER)

test-e2e-chart: ## Install the chart and run a real SQLMesh project through it
	DAGCTL_E2E_KUBECONFIG=$(E2E_KUBECONFIG) DAGCTL_E2E_IMAGE=$(E2E_IMAGE) \
		DAGCTL_E2E_IMAGE_V2=$(E2E_IMAGE_V2) \
		pytest tests/e2e/test_chart.py -v

e2e-down: ## Delete the disposable cluster
	kind delete cluster --name $(E2E_CLUSTER) --kubeconfig $(E2E_KUBECONFIG)

e2e: e2e-up e2e-images test-e2e-chart ## Create the cluster, build images, run the chart test

# Complete workflow for test PyPI
release-test: clean build verify upload-test ## Complete release workflow for Test PyPI

# Show current version
version: ## Show current version
	@grep "^version" pyproject.toml | sed 's/version = "\(.*\)"/\1/'
