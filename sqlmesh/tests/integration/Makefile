CLUSTER_NAME := dagctl-sqlmesh-test
KIND_CONFIG := kind-config.yaml
PG_MANIFEST := manifests/postgres.yaml

.PHONY: up down test clean status

up: cluster postgres wait-pg  ## Bring up Kind + Postgres

cluster:
	@echo "Creating Kind cluster..."
	kind create cluster --config $(KIND_CONFIG) --name $(CLUSTER_NAME) 2>/dev/null || true

postgres:
	@echo "Deploying Postgres..."
	kubectl apply -f $(PG_MANIFEST)

wait-pg:
	@echo "Waiting for Postgres readiness..."
	kubectl -n dagctl-test wait --for=condition=ready pod -l app=postgres --timeout=120s

down:  ## Tear down Kind cluster
	kind delete cluster --name $(CLUSTER_NAME)

test: up  ## Run integration tests
	cd ../.. && pytest tests/integration/ -v -m integration
	$(MAKE) down

status:  ## Show cluster and pod status
	@kind get clusters 2>/dev/null | grep $(CLUSTER_NAME) && echo "Cluster: running" || echo "Cluster: not found"
	@kubectl -n dagctl-test get pods 2>/dev/null || true

clean: down  ## Full cleanup
	rm -rf project/db.duckdb project/.cache
