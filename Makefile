.PHONY: bootstrap proto proto-deps openapi lint sqlc test test-int cover-auth cover-job cover-candidate cover-application cover-notification \
	ai-sync ai-lint ai-test ai-test-int ai-cover minio-image opensearch-image infra-up obs-up up down down-v migrate seed smoke chaos-ai obs-check db-init search-rebuild search-reconcile logs web-up web-install web-dev web-test web-lint web-gen e2e \
	load load-read load-submit

# Compose stack (deploy/docker), project name smarthire. Paths are absolute
# and MSYS_NO_PATHCONV stops Git Bash on Windows from rewriting them.
COMPOSE_DIR := $(CURDIR)/deploy/docker
COMPOSE := MSYS_NO_PATHCONV=1 docker compose -p smarthire \
	--project-directory $(COMPOSE_DIR) --env-file $(CURDIR)/.env \
	-f $(COMPOSE_DIR)/docker-compose.infra.yml \
	-f $(COMPOSE_DIR)/docker-compose.obs.yml \
	-f $(COMPOSE_DIR)/docker-compose.yml
GATEWAY_URL ?= http://localhost:8080
WEB_URL ?= http://localhost:3001
SMOKE_ORIGIN ?= http://localhost:3001
# Redpanda dev listener; an IPv4 literal because the port is published on
# 127.0.0.1 only and localhost may resolve to ::1.
KAFKA_ADDR ?= 127.0.0.1:19092

bootstrap:
	go install github.com/bufbuild/buf/cmd/buf@v1.75.0
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
	go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@v4.20.1
	go run ./tools/cmd/keygen -out deploy/docker/secrets/jwt.pem
	@test -f .env || { cp .env.example .env && echo "created .env from .env.example"; }

# Deliberately bumps buf deps (rewrites buf.lock); run, then `make proto`, and commit both.
proto-deps:
	cd contracts/proto && buf dep update

proto:
	cd contracts/proto && buf generate
	cd contracts/proto && buf generate --template buf.gen.python.yaml --path smarthire/ai
	cd gen/go && go mod tidy
	$(MAKE) openapi

openapi:
	go run ./tools/cmd/openapimerge -gen contracts/openapi/gen/gateway.swagger.json -hand contracts/openapi/gateway.handwritten.yaml -out contracts/openapi/gateway.yaml

lint:
	cd contracts/proto && buf lint
	@for d in $$(go list -f '{{.Dir}}' -m); do \
		echo "golangci-lint $$d"; (cd $$d && golangci-lint run ./...) || exit 1; \
	done

sqlc:
	@for s in auth job candidate application notification; do \
		MSYS_NO_PATHCONV=1 docker run --rm -v "$(CURDIR)/services/$$s:/src" -w /src sqlc/sqlc:1.29.0 generate || exit 1; \
	done

test:
	@for d in $$(go list -f '{{.Dir}}' -m); do \
		echo "go test $$d"; (cd $$d && go test ./...) || exit 1; \
	done

# Candidate integration tests run the locally built MinIO image (ADR 0008).
# Loops over the Go workspace modules: services/ai is Python, not a Go module.
test-int: minio-image opensearch-image
	@for d in $$(go list -f '{{.Dir}}' -m); do \
		echo "go test -tags integration $$d"; (cd $$d && go test -count=1 -tags integration ./...) || exit 1; \
	done

cover-auth:
	cd services/auth && go test -coverprofile=coverage.out ./internal/domain/... ./internal/app/... && \
		go tool cover -func=coverage.out | awk '/^total:/ { sub("%","",$$3); printf "total coverage: %s%%\n", $$3; if ($$3+0 < 70) { print "coverage below 70%"; exit 1 } }'

cover-job:
	cd services/job && go test -coverprofile=coverage.out ./internal/domain/... ./internal/app/... && \
		go tool cover -func=coverage.out | awk '/^total:/ { sub("%","",$$3); printf "total coverage: %s%%\n", $$3; if ($$3+0 < 70) { print "coverage below 70%"; exit 1 } }'

cover-candidate:
	cd services/candidate && go test -coverprofile=coverage.out ./internal/domain/... ./internal/app/... && \
		go tool cover -func=coverage.out | awk '/^total:/ { sub("%","",$$3); printf "total coverage: %s%%\n", $$3; if ($$3+0 < 70) { print "coverage below 70%"; exit 1 } }'

cover-application:
	cd services/application && go test -coverprofile=coverage.out ./internal/domain/... ./internal/app/... && \
		go tool cover -func=coverage.out | awk '/^total:/ { sub("%","",$$3); printf "total coverage: %s%%\n", $$3; if ($$3+0 < 70) { print "coverage below 70%"; exit 1 } }'

cover-notification:
	cd services/notification && go test -coverprofile=coverage.out ./internal/domain/... ./internal/app/... && \
		go tool cover -func=coverage.out | awk '/^total:/ { sub("%","",$$3); printf "total coverage: %s%%\n", $$3; if ($$3+0 < 70) { print "coverage below 70%"; exit 1 } }'

# Python AI service (services/ai, uv). ai-test runs unit tests only (no Docker);
# ai-cover runs unit + integration tests together and needs Docker.
AI_DIR := services/ai

ai-sync:
	cd $(AI_DIR) && uv sync --frozen

ai-lint:
	cd $(AI_DIR) && uv run ruff check . && uv run ruff format --check . && uv run mypy src

ai-test:
	cd $(AI_DIR) && uv run pytest tests/unit

ai-test-int: minio-image
	cd $(AI_DIR) && uv run pytest -m integration tests/integration

ai-cover: minio-image
	cd $(AI_DIR) && uv run pytest -m "integration or not integration" --cov=ai_service \
		--cov-report=term --cov-fail-under=70 tests

# MinIO server + mc built from the official GitHub source at pinned release
# tags (E-R2, ADR 0008) as smarthire/minio:RELEASE.2025-04-22T22-12-26Z;
# compose and testcontainers use this local image.
minio-image:
	$(COMPOSE) build minio

# OpenSearch 2.19.2 + analysis-icu for the job read model (ADR 0009).
opensearch-image:
	$(COMPOSE) build opensearch

infra-up: minio-image opensearch-image
	$(COMPOSE) up -d --wait postgres redis redpanda redpanda-console minio opensearch qdrant mailpit
	$(COMPOSE) run --rm topics-init && $(COMPOSE) run --rm minio-init

obs-up:
	$(COMPOSE) up -d otel-collector tempo loki prometheus grafana

# Builds and starts everything, then waits until the gateway listens (it only
# starts serving once it has fetched the auth JWKS) and until a job RPC
# succeeds through it (job's /readyz answers before its gRPC server listens).
up:
	$(COMPOSE) up -d --build
	@echo "waiting for gateway at $(GATEWAY_URL)"; \
	for i in $$(seq 1 60); do \
		curl -fsS -o /dev/null $(GATEWAY_URL)/healthz && { echo "gateway is up"; exit 0; }; \
		sleep 1; \
	done; \
	echo "gateway did not become healthy"; $(COMPOSE) logs --tail=50 auth gateway; exit 1
	@echo "waiting for job service at $(GATEWAY_URL)/v1/jobs"; \
	for i in $$(seq 1 60); do \
		curl -fsS -o /dev/null $(GATEWAY_URL)/v1/jobs && { echo "job service is up"; exit 0; }; \
		sleep 1; \
	done; \
	echo "job service did not become reachable"; $(COMPOSE) logs --tail=50 job gateway; exit 1
	@echo "waiting for candidate service at $(GATEWAY_URL)/v1/cvs"; \
	for i in $$(seq 1 60); do \
		test "$$(curl -s -o /dev/null -w '%{http_code}' $(GATEWAY_URL)/v1/cvs)" = 401 && { echo "candidate service is up"; exit 0; }; \
		sleep 1; \
	done; \
	echo "candidate service did not become reachable"; $(COMPOSE) logs --tail=50 candidate gateway; exit 1
	@echo "waiting for application service at $(GATEWAY_URL)/v1/applications"; \
	for i in $$(seq 1 60); do \
		test "$$(curl -s -o /dev/null -w '%{http_code}' $(GATEWAY_URL)/v1/applications)" = 401 && { echo "application service is up"; exit 0; }; \
		sleep 1; \
	done; \
	echo "application service did not become reachable"; $(COMPOSE) logs --tail=50 application gateway; exit 1
	@echo "waiting for notification service at $(GATEWAY_URL)/v1/notifications"; \
	for i in $$(seq 1 60); do \
		test "$$(curl -s -o /dev/null -w '%{http_code}' $(GATEWAY_URL)/v1/notifications)" = 401 && { echo "notification service is up"; exit 0; }; \
		sleep 1; \
	done; \
	echo "notification service did not become reachable"; $(COMPOSE) logs --tail=50 notification gateway; exit 1
	@echo "waiting for web at $(WEB_URL)"; \
	for i in $$(seq 1 60); do \
		curl -fsS -o /dev/null $(WEB_URL)/ && { echo "web is up"; exit 0; }; \
		sleep 1; \
	done; \
	echo "web did not become reachable"; $(COMPOSE) logs --tail=50 web; exit 1

web-up:
	$(COMPOSE) up -d --build web

down:
	$(COMPOSE) --profile tools down

# Removes the project's volumes (Postgres, Redis, Redpanda, MinIO data). The compose
# project "smarthire" is shared across git worktrees, so this wipes them all.
down-v:
	$(COMPOSE) --profile tools down -v

# Re-runs the auth, job, candidate, application and ai migrations (the one-shot *-migrate containers).
migrate:
	$(COMPOSE) run --rm auth-migrate && $(COMPOSE) run --rm job-migrate && \
		$(COMPOSE) run --rm candidate-migrate && $(COMPOSE) run --rm application-migrate && \
		$(COMPOSE) run --rm notification-migrate && \
		$(COMPOSE) run --rm ai-migrate

# Postgres init scripts only run on a fresh volume: creates application_db
# and its role on an existing one (idempotent).
db-init:
	$(COMPOSE) up -d --wait postgres
	$(COMPOSE) exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/05-create-application-db.sql
	$(COMPOSE) exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/06-create-notification-db.sql

seed:
	$(COMPOSE) run --rm auth-seed

# Job search read model (ADR 0009): zero-downtime rebuild from Postgres, and
# a count/version comparison of open jobs (exit 2 on mismatch).
search-rebuild:
	$(COMPOSE) run --rm job-projector rebuild

search-reconcile:
	$(COMPOSE) run --rm job-projector reconcile

# Ends with a read-model reconcile: open jobs in Postgres vs OpenSearch.
smoke:
	go run ./tools/cmd/smoke -base $(GATEWAY_URL) -origin $(SMOKE_ORIGIN) -kafka $(KAFKA_ADDR)
	$(COMPOSE) run --rm job-projector reconcile

# Telemetry pipeline check (ADR 0013): service metrics in Prometheus, logs in
# Loki, alert rules loaded. Run after `make smoke` so there is fresh traffic.
obs-check:
	go run ./tools/cmd/obscheck

# M3 chaos run (ADR 0011): with ai-api stopped every application must end in
# NEEDS_MANUAL_REVIEW and the application service's AI breaker must open.
# ai-api is started again even when the run fails.
chaos-ai:
	$(COMPOSE) stop ai-api
	@status=0; \
	go run ./tools/cmd/smoke -chaos-ai -base $(GATEWAY_URL) -origin $(SMOKE_ORIGIN) -kafka $(KAFKA_ADDR) || status=$$?; \
	if [ $$status -eq 0 ]; then \
		if $(COMPOSE) logs --since 10m application | grep 'circuit breaker state changed' | grep -q '"to":"open"'; then \
			echo "PASS chaos: ai breaker opened"; \
		else \
			echo "FAIL chaos: ai breaker did not open"; status=1; \
		fi; \
	fi; \
	$(COMPOSE) start ai-api; \
	exit $$status

# k6 load tests (spec M5 §6) run in the grafana/k6 image on the Compose
# network against the gateway; summaries go to load/k6/out/ (gitignored).
# pwd -W gives Git Bash on Windows a Docker-friendly path; plain pwd elsewhere.
K6 := MSYS_NO_PATHCONV=1 docker run --rm --network smarthire \
	-v "$$(pwd -W 2>/dev/null || pwd)/load/k6:/scripts" grafana/k6:0.57.0
K6_BASE_URL ?= http://gateway:8080

K6_READ := $(K6) run --summary-export /scripts/out/read-jobs.json /scripts/read-jobs.js -e BASE_URL=$(K6_BASE_URL)
K6_SUBMIT := $(K6) run --summary-export /scripts/out/submit-applications.json /scripts/submit-applications.js -e BASE_URL=$(K6_BASE_URL)

# Readiness probe of `make load`: $(call load_wait,<gateway url>,<tries>) waits
# until the gateway is up and candidate answers through it (401 on /v1/cvs
# without a token). LOAD_READY_URL/LOAD_READY_TRIES only exist to simulate a
# failed wait after the override; the restore always probes GATEWAY_URL.
LOAD_READY_URL ?= $(GATEWAY_URL)
LOAD_READY_TRIES ?= 60
load_wait = ok=; for i in $$(seq 1 $(2)); do \
		if curl -fsS -o /dev/null $(1)/healthz 2>/dev/null && \
			test "$$(curl -s -o /dev/null -w '%{http_code}' $(1)/v1/cvs)" = 401; then ok=1; break; fi; \
		sleep 1; \
	done; \
	[ -n "$$ok" ] || { echo "gateway/candidate not ready at $(1)"; false; }

load-read:
	@mkdir -p load/k6/out
	$(K6_READ)

load-submit:
	@mkdir -p load/k6/out
	$(K6_SUBMIT)

# Applies docker-compose.load.yml (no rate limits, huge daily quota) to gateway
# and candidate, runs both scenarios and exits with the first failing status.
# One shell: the EXIT trap (also reached on INT/TERM) restores the normal
# config whatever happens after the override, and waits until the gateway and
# candidate answer again. No $(MAKE) inside, so `make -n load` only prints.
load:
	@mkdir -p load/k6/out
	@restore() { \
		echo "restoring normal gateway/candidate config"; \
		$(COMPOSE) up -d --no-deps gateway candidate && { $(call load_wait,$(GATEWAY_URL),60); } && echo "normal config restored"; \
	}; \
	trap 'restore' EXIT; trap 'exit 130' INT; trap 'exit 143' TERM; \
	$(COMPOSE) -f $(COMPOSE_DIR)/docker-compose.load.yml up -d --no-deps gateway candidate || exit $$?; \
	echo "waiting for gateway and candidate at $(LOAD_READY_URL)"; \
	{ $(call load_wait,$(LOAD_READY_URL),$(LOAD_READY_TRIES)); } || exit 1; \
	status=0; \
	$(K6_READ) || status=$$?; \
	$(K6_SUBMIT) || { s=$$?; [ $$status -ne 0 ] || status=$$s; }; \
	exit $$status

logs:
	$(COMPOSE) logs -f --tail=100

# Web app (web/, Vite + React). Needs Node and pnpm.
web-install:
	cd web && pnpm install --frozen-lockfile

web-dev:
	cd web && pnpm dev

web-test:
	cd web && pnpm coverage

web-lint:
	cd web && pnpm lint

web-gen:
	cd web && pnpm gen:api

# Playwright E2E against the running stack (web at http://localhost:3001, override with E2E_BASE_URL).
# Needs `make infra-up obs-up up migrate` first.
e2e:
	cd web && pnpm exec playwright install chromium && pnpm e2e
