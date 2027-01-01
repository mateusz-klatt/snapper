.PHONY: android-check android-build help system-deps setup setup-full worktree local-plugin mcp-pat py-refresh mcp-refresh actions-refresh refresh update pre-refresh sync-gitlinks sync-docker-tool-pins fmt fmt-fix lint lint-fix typecheck test test-serial test-pg-witness test-integration test-coordinators cov cov-serial cov-xml migrate-dev-sqlite _force-test-db check fix check-all fix-all check-exclusions check-complexity-ratchet check-docstrings check-no-comments check-main-guard check-temporal-mutations check-init-files check-vendor-neutral check-pydantic-routes check-egress-compose check-delegate-boundary check-read-visibility-boundary move-imports run-server uat-db-up uat-db-schema uat-db-refresh uat-setup run-uat run-server-uat dev-uat run-static research-market-snapshots reconcile-aliases run-polygon-aggregates run-polygon-load run-polygon run-polygon-grouped run-polygon-grouped-candles backfill-kraken-equities-candles migrate-dev migrate-prod dev-backend dev-notify dev-all dev-frontend run-broker run-feed run-executor run-trader-zmq zmq-logger ui-setup ui-refresh ui-dev ui-build ui-typecheck ui-lint ui-lint-fix ui-format ui-format-fix ui-dead-code ui-dead-code-fix ui-check ui-fix ui-gen-api-types ui-gen-ws-types ui-gen-zod ui-gen-api-zod ui-gen-entities ui-gen-permissions ui-gen-types ui-check-types ui-test ui-test-serial ui-cov ui-cov-serial ui-i18n-check ui-i18n-check-alerts ui-i18n-check-market ts-bridge bridge-regen bridge-check ios-gen-types ios-i18n-check gen-backend-i18n-catalog docker-build-dev docker-build-prod docker-migrate-dev docker-migrate-prod docker-push docker-run docker-run-static docker-research-market-snapshots docker-reconcile-aliases docker-polygon-aggregates docker-polygon-load docker-polygon docker-polygon-grouped docker-stop restart-frontend restart-backend restart-all server-check docs-pdf sonar-report clean

.PHONY: docker-release-preflight docker-upgrade-prod

help:
	$(info Snapper Makefile - Authoritative Development Workflow)
	$(info )
	$(info Setup:)
	$(info system-deps Install system dependencies [Linux/macOS])
	$(info setup       Create virtual environment and install dependencies)
	$(info pre-refresh Sync pre-commit hooks with pyproject versions)
	$(info py-refresh      Refresh Python dependencies [newest releases at least 2 days old])
	$(info mcp-refresh     Refresh snapper-mcp dependencies [upgrade to latest])
	$(info actions-refresh Bump GitHub Actions versions across all workflow files)
	$(info refresh         Refresh pre-commit, Python, UI, snapper-mcp deps + Actions)
	$(info update      Refresh deps, local tools, and Dockerfile tool pins)
	$(info setup-full  Install system deps + setup [Linux/macOS only])
	$(info local-plugin Render local Snapper MCP plugin into data/ + patch ~/.claude/settings.json)
	$(info mcp-pat     Mint long-lived MCP delegate JWT to data/dev-pat.json [admin creds from seed: data/ -> proprietary/ -> bundled OSS, mcp profile preferred over dev])
	$(info )
	$(info Quality Gates:)
	$(info fmt                       Check formatting [ruff, black, isort])
	$(info fmt-fix                   Auto-fix formatting [ruff, isort, black])
	$(info lint                      Run linting checks [ruff])
	$(info lint-fix                  Auto-fix linting issues [ruff --fix])
	$(info typecheck                 Run type checking [mypy])
	$(info test                      Run unit tests in parallel [pytest -n auto, isolated SQLite dev.db])
	$(info test-serial               Run unit tests sequentially [debugging, isolated SQLite dev.db])
	$(info test-integration          Run paper-mode E2E integration tests [tests/integration/])
	$(info test-pg-witness           Run the PostgreSQL cases the default suite skips [needs SNAPPER_PG_WITNESS_URL])
	$(info test-coordinators         Check paper positions, shard ownership and restart recovery)
	$(info cov                       Run tests with coverage [parallel, 100% required, isolated SQLite dev.db])
	$(info cov-serial                Run tests with coverage [sequential, isolated SQLite dev.db])
	$(info cov-xml                   Run tests with coverage + export XML [for SonarCloud])
	$(info sync-gitlinks             Point submodule gitlinks at their reviewed origin/master)
	$(info migrate-dev-sqlite        Rebuild ./data/dev.db SQLite fixture used by test/cov)
	$(info                           override TEST_DB_URL to opt into Postgres test runs [staging only])
	$(info check                     Backend quality checks [fmt + lint + typecheck])
	$(info fix                       Backend quality fixes [fmt-fix + lint-fix + move-imports])
	$(info check-all                 Complete quality gate [check + ui + type drift + exclusions + cov])
	$(info check-exclusions          Fail if pragma/noqa/ignore comments exist [strict])
	$(info check-complexity-ratchet  Reject new or increased Ruff complexity debt)
	$(info check-docstrings          Check docstring compliance [Google/BDD style])
	$(info check-no-comments         Fail if Python hash comments exist [strict])
	$(info check-main-guard          Validate __main__ blocks use raise SystemExit)
	$(info check-delegate-boundary    Fail if delegate agent-plane imports the bus or data layer)
	$(info check-read-visibility-boundary Fail if a mutation route statically reaches the wallet read plane)
	$(info                           proves same-request AST reachability inside src/snapper/server only)
	$(info                           does NOT prove anything about claim-mediated cross-request flows -)
	$(info                           a JWT claim minted under the read plane and consumed as write)
	$(info                           authority on a LATER request has no call-graph edge to follow; that)
	$(info                           class is covered by scoping.require_tradable_active_wallet instead)
	$(info                           see the script docstring for the full list of non-claims)
	$(info check-pydantic-routes     Fail if FastAPI routes use dict/Any/Response on I/O)
	$(info check-init-files          Validate __init__.py files are empty [strict])
	$(info check-temporal-mutations  Fail if forbidden temporal mutations exist)
	$(info check-vendor-neutral      Fail if vendor-specific restricted terms are used)
	$(info check-egress-compose      Reject unsafe snapper-egress compose wiring)
	$(info fix-all                   Complete quality fixes [backend + frontend])
	$(info )
	$(info Application:)
	$(info run-server                 Start web dashboard [production mode])
	$(info run-static                 Refresh symbol mappings and underlyings)
	$(info research-market-snapshots  Poll whole-market snapshots for research)
	$(info reconcile-aliases          Close SCD2 alias rows for symbols whose capability is deactivated [idempotent])
	$(info run-polygon-aggregates     Download Polygon OHLCV to CSV cache [no DB write; settings symbols; ["*"] = all mapped])
	$(info run-polygon-load           Load cached Polygon CSVs into the DB [cache-only, no API])
	$(info run-polygon                 Download then load Polygon OHLCV [run-polygon-aggregates + run-polygon-load])
	$(info run-polygon-grouped        Download Polygon grouped daily to CSV [CLI])
	$(info run-polygon-grouped-candles Load grouped-daily cache as 1d native candles [needs EXCHANGE=venue CUT_DATE=YYYY-MM-DD])
	$(info backfill-kraken-equities-candles Backfill Kraken Equities candles from configured instruments)
	$(info migrate-dev                Run migrations + seed dev data)
	$(info migrate-prod               Run migrations + seed prod data)
	$(info docker-release-preflight   Verify the release image, CLI and Compose mounts)
	$(info docker-upgrade-prod        Migrate an existing production DB without seeding)
	$(info )
	$(info UAT [local Postgres, reads $$(UAT_ENV) = .env.uat, never .env]:)
	$(info uat-db-up      Start the dev-profile Postgres and create the UAT database)
	$(info uat-db-schema  Migrate the UAT database to head and seed it [seed is a no-op if users exist])
	$(info uat-db-refresh Copy a recent market-data window from the read-only source into UAT)
	$(info                control-plane tables [users/operators/wallets/settings] are NOT touched)
	$(info uat-setup      uat-db-up + uat-db-schema + uat-db-refresh)
	$(info run-server-uat Start the UAT backend alone on :8000)
	$(info run-uat        Alias of run-server-uat [kept for muscle memory])
	$(info dev-uat        Start UAT backend :8000 + frontend :3000 together [Ctrl-C stops both])
	$(info )
	$(info Development [hot reload]:)
	$(info dev-backend  Start backend with auto-reload [REST + WS + ZMQ broker in-process])
	$(info dev-notify   Start APNs notify sidecar [ZMQ alerts.* -> APNs HTTP/2])
	$(info dev-all      Start backend + notify sidecar in parallel [Ctrl-C stops both])
	$(info dev-frontend Start frontend dev server [Vite with HMR + proxy])
	$(info dev-uat      Start UAT backend + frontend in parallel [reads $$(UAT_ENV), Ctrl-C stops both])
	$(info )
	$(info ZeroMQ IPC:)
	$(info run-broker     Start ZMQ broker for message routing)
	$(info run-feed       Start market data feed publisher)
	$(info run-executor   Start execution service)
	$(info run-trader-zmq Start ZMQ-enabled trader [paper mode])
	$(info zmq-logger     Start ZMQ message logger [debug tool])
	$(info )
	$(info UI [pnpm]:)
	$(info ui-setup           Install UI dependencies with pnpm)
	$(info ui-refresh         Clean install UI dependencies)
	$(info ui-dev             Start Vite dev server)
	$(info ui-build           Build UI for production)
	$(info ui-lint            Lint UI code)
	$(info ui-lint-fix        Auto-fix UI linting errors)
	$(info ui-format          Check UI code formatting [CI-style])
	$(info ui-format-fix      Format UI code with Prettier)
	$(info ui-dead-code       Check for dead code in UI)
	$(info ui-dead-code-fix   Auto-fix dead code in UI)
	$(info ui-gen-api-types   Generate TypeScript types from OpenAPI)
	$(info ui-gen-ws-types    Generate TypeScript types from WebSocket)
	$(info ui-gen-zod         Generate Zod schemas from WebSocket)
	$(info ui-gen-api-zod     Generate Zod schemas from OpenAPI)
	$(info ui-gen-entities    Generate entity types from WebSocket)
	$(info ui-gen-permissions Generate permissions types from backend)
	$(info ui-gen-types       Generate all frontend types)
	$(info ui-check-types     Check for uncommitted type drift [CI])
	$(info ui-test            Run UI tests [vitest])
	$(info ui-test-serial     Run UI tests sequentially [debugging])
	$(info ui-cov             Run UI tests with coverage)
	$(info ui-cov-serial      Run UI tests with coverage sequentially [debugging])
	$(info ui-i18n-check      Check for hardcoded user-facing strings in frontend)
	$(info ui-i18n-check-alerts Verify iOS alerts.* catalog matches frontend JSON)
	$(info ui-i18n-check-market Verify iOS market.* catalog matches frontend JSON)
	$(info ui-check           UI quality checks [lint + format + dead-code + i18n])
	$(info ui-fix             UI quality fixes)
	$(info )
	$(info Android [snapper-android submodule]:)
	$(info android-check Build APK, run unit tests and lint [requires JDK + Android SDK])
	$(info android-build Build the native debug APK)
	$(info )
	$(info iOS [snapper-ios submodule]:)
	$(info ios-gen-types Generate Swift types from OpenAPI + WebSocket [writes into submodule])
	$(info gen-backend-i18n-catalog Generate backend alert i18n catalogs from iOS xcstrings)
	$(info Other iOS targets live in the snapper-ios submodule \(cd ios && make ...\))
	$(info )
	$(info Docker:)
	$(info docker-build-dev              Build Docker image [caller UID])
	$(info docker-build-prod             Build Docker image [UID 888, --pull])
	$(info docker-migrate-dev            Run migrations + seed dev data in Docker)
	$(info docker-migrate-prod           Run migrations + seed prod data in Docker)
	$(info docker-push                   Push Docker image [commit tag first, then latest])
	$(info docker-run                    Run Docker container [background])
	$(info docker-run-static             Refresh symbol mappings and underlyings in Docker)
	$(info docker-research-market-snapshots  Poll whole-market snapshots for research in Docker)
	$(info docker-reconcile-aliases      Close SCD2 alias rows whose capability is deactivated in Docker [idempotent])
	$(info docker-polygon-aggregates     Download Polygon OHLCV to CSV cache in Docker [no DB write; settings symbols; ["*"] = all mapped])
	$(info docker-polygon-load           Load cached Polygon CSVs into the DB in Docker [cache-only, no API])
	$(info docker-polygon                 Download then load Polygon OHLCV in Docker [docker-polygon-aggregates + docker-polygon-load])
	$(info docker-polygon-grouped        Download Polygon grouped daily to CSV in Docker)
	$(info docker-stop                   Stop Docker container)
	$(info restart-frontend              Recreate Caddy sidecar [uses current image; prepend docker-build-{dev,prod} to rebuild])
	$(info restart-backend               Recreate backend only [broker/feed remain running; uses current image])
	$(info restart-all                   Recreate full stack [WARNING: drops ticks; uses current image])
	$(info server-check                  Health check server [cross-platform])
	$(info )
	$(info Docs:)
	$(info docs-pdf Export README + docs/*.md into frontend/public/snapper.pdf [frontend submodule])
	$(info )
	$(info Code Maintenance:)
	$(info move-imports Move all imports to top of Python files)
	$(info )
	$(info Cleanup:)
	$(info clean Remove build artifacts and caches [cross-platform])
	@:

ifeq ($(OS),Windows_NT)
  SHELL      := cmd.exe
  .SHELLFLAGS := /c
  export PYTHONUTF8 := 1
  PYTHON   := python
  VENV_PY  := .venv\Scripts\python
  DEVNULL  := NUL
else
  DEVNULL  := /dev/null
  UNAME_S := $(shell uname -s)
  ifeq ($(UNAME_S),Darwin)
    PYTHON := $(shell which python3.14 2>/dev/null || which python3)
  else
    PYTHON := $(shell which python3.14 2>/dev/null || which python3)
  endif
  VENV_PY  := .venv/bin/python
endif

DOCKER_NAME := snapper
IMAGE_NAME := klattm/snapper
IMAGE_TAG := latest
SNAPPER_IMAGE ?= $(IMAGE_NAME):$(IMAGE_TAG)
SNAPPER_STRATEGIES_DIR ?= ./proprietary
SNAPPER_EXPECTED_REVISION ?= $(IMAGE_REVISION)
SNAPPER_RELEASE_PYTHON ?= python3
export SNAPPER_IMAGE SNAPPER_STRATEGIES_DIR

# Which commit an image was built from. Local changes outside data/ add "-dirty",
# because the image then differs from the commit it names.
GIT_DIRTY = $(if $(shell git status --porcelain -- . ":!data"),-dirty)
IMAGE_REVISION = $(shell git rev-parse HEAD)$(GIT_DIRTY)
IMAGE_COMMIT_TAG = $(shell git rev-parse --short=9 HEAD)$(GIT_DIRTY)
IMAGE_BUILD_ARGS = --label org.opencontainers.image.revision=$(IMAGE_REVISION) -t $(IMAGE_NAME):$(IMAGE_TAG) -t $(IMAGE_NAME):$(IMAGE_COMMIT_TAG)

# Both tags must name one image before a push. A later build of another commit
# moves IMAGE_TAG, and going back to this commit would then publish two images as one.
# Make ignores the exit status of a shell call, so a failed read has to lack the "read" mark.
IMAGE_ID = $(call ID_WHEN_READ,$(shell docker image inspect --format "{{.Id}}" $(IMAGE_NAME):$(1) && echo read))
ID_WHEN_READ = $(if $(filter read,$(1)),$(firstword $(1)))
IMAGE_TAGS_AGREE = $(and $(call IMAGE_ID,$(IMAGE_COMMIT_TAG)),$(filter $(call IMAGE_ID,$(IMAGE_COMMIT_TAG)),$(call IMAGE_ID,$(IMAGE_TAG))))
PYRUN := $(VENV_PY) -m

PYTEST_TIMEOUT := --timeout=60

ifeq ($(OS),Windows_NT)
  BRIDGE_TEST := npm run test -- --testTimeout=30000
else
  BRIDGE_TEST := npm run test
endif
ROOT_DIR := $(CURDIR)
SERVER_PORT ?= 8000
UI_DIR := frontend

# One-shot containers join the compose network so public market-data calls can
# reach the snapper-egress VPN pool; on the default bridge they fail closed.
# Set DOCKER_NETWORK= to opt out, or to another name for a different compose project.
DOCKER_NETWORK ?= snapper_snapper-internal
DOCKER_NETWORK_ARG = $(if $(DOCKER_NETWORK),$(if $(shell docker network inspect "$(DOCKER_NETWORK)" >$(DEVNULL) 2>&1 && echo yes),--network "$(DOCKER_NETWORK)",$(warning docker network $(DOCKER_NETWORK) not found; one-shot containers use the default bridge and public market-data calls will fail closed)))
DOCKER_BASE = docker run --env-file "$(CURDIR)/.env" -v "$(CURDIR)/data":/app/data $(DOCKER_NETWORK_ARG)
DOCKER_RUN = $(DOCKER_BASE) --rm "$(SNAPPER_IMAGE)"

# Mount an existing private seed directory even if its contents cannot be listed.
# db-seed --check checks access from the container before db-init changes the database.
SEED_DIR := proprietary/data/seed
DOCKER_SEED_MOUNT = --mount "type=bind,source=$(CURDIR)/$(SEED_DIR),target=/app/$(SEED_DIR),readonly"
DOCKER_SEED_ARG = $(if $(wildcard $(SEED_DIR)),$(DOCKER_SEED_MOUNT))
DOCKER_SEED = $(DOCKER_BASE) $(DOCKER_SEED_ARG) --rm "$(SNAPPER_IMAGE)" db-seed
SNAPPER_SEED_DIR ?= $(SEED_DIR)
PROD_SEED_SOURCE = $(if $(filter /%,$(SNAPPER_SEED_DIR)),$(SNAPPER_SEED_DIR),$(CURDIR)/$(SNAPPER_SEED_DIR))
DOCKER_RELEASE_RUN = $(DOCKER_BASE) --pull=never --rm "$(SNAPPER_IMAGE)"
DOCKER_RELEASE_SEED = $(DOCKER_BASE) --pull=never --rm --mount "type=bind,source=$(PROD_SEED_SOURCE),target=/app/proprietary/data/seed,readonly" "$(SNAPPER_IMAGE)" db-seed
DOCKER_RELEASE_PREFLIGHT = $(SNAPPER_RELEASE_PYTHON) scripts/check_release_image.py --image "$(SNAPPER_IMAGE)" --strategies-dir "$(SNAPPER_STRATEGIES_DIR)" --expected-revision "$(SNAPPER_EXPECTED_REVISION)"
GENSCRIPT := @$(VENV_PY) scripts/generate_types.py
PNPM := @cd $(UI_DIR) && pnpm
export SKIP_INSTALL_SIMPLE_GIT_HOOKS := 1
PRETTIER := $(PNPM) exec prettier --write
PYTEST_PARALLEL := $(shell $(PYTHON) -c "import math,os; cpus = os.cpu_count() or 1; print('' if cpus <= 1 else '-n ' + str(min(6, max(1, math.ceil(cpus / 2)))))")
PY_DIRS := src tests scripts $(wildcard proprietary/src) $(wildcard proprietary/tests) $(wildcard integrations/snapper-delegate/src) $(wildcard integrations/snapper-delegate/tests)

system-deps:
ifeq ($(OS),Windows_NT)
	$(info On Windows, please manually install:)
	$(info - Microsoft C++ Build Tools or Visual Studio)
	$(info - curl [usually available in Windows 10+])
else ifeq ($(shell uname),Darwin)
	@echo "Detected macOS"
else ifeq ($(shell command -v apt-get 2>/dev/null),)
	@echo "Detected RHEL/CentOS - using yum"
	@sudo yum groupinstall -y "Development Tools"
	@sudo yum install -y curl
else
	@echo "Detected Ubuntu/Debian - using apt-get"
	@sudo apt-get update
	@sudo apt-get install -y --no-install-recommends build-essential curl
endif
	@(corepack --version 2>/dev/null && echo "corepack already installed") || (echo "Installing corepack..." && sudo npm install -g --ignore-scripts corepack)
	@corepack enable

setup:
	$(info Setting up development environment...)
	$(PYTHON) -m venv .venv
	$(PYRUN) pip install --upgrade pip
	$(VENV_PY) scripts/pin_locked_charset_normalizer.py
	$(PYRUN) pip install --upgrade poetry
	$(PYRUN) poetry install --with dev --with cloud
	$(VENV_PY) scripts/install_pre_commit.py
	$(info Setup completed!)

setup-full: system-deps setup

WORKTREE_DIR = $(abspath $(ROOT_DIR)/../snapper-wt-$(NAME))

worktree:
ifeq ($(OS),Windows_NT)
	$(error The worktree target requires a POSIX shell)
else
	@test -n "$(NAME)" || { echo "Usage: make worktree NAME=<slug>"; exit 1; }
	git worktree add -b wt/$(NAME) $(WORKTREE_DIR) master
	git -C $(WORKTREE_DIR) submodule update --init frontend integrations/snapper-mcp integrations/snapper-delegate ios android proprietary
	printf 'DB_URL=sqlite+aiosqlite:///./data/dev.db\n' > $(WORKTREE_DIR)/.env
	chmod 644 $(WORKTREE_DIR)/.env
	cd $(WORKTREE_DIR) && PYTHON_KEYRING_BACKEND=keyring.backends.null.Keyring $(MAKE) setup
	$(WORKTREE_DIR)/.venv/bin/python -c "import snapper; p = snapper.__file__; assert p.startswith(r'$(WORKTREE_DIR)'), p; print('worktree venv OK:', p)"
	cd $(WORKTREE_DIR) && $(MAKE) ui-setup
	@if [ ! -e $(WORKTREE_DIR)/frontend/dist ] && [ -d $(ROOT_DIR)/frontend/dist ]; then ln -s $(ROOT_DIR)/frontend/dist $(WORKTREE_DIR)/frontend/dist; fi
	cd $(WORKTREE_DIR)/integrations/snapper-mcp && npm ci
	@echo "Worktree ready: $(WORKTREE_DIR) (branch wt/$(NAME))"
endif

local-plugin:
	$(info Rendering local Snapper MCP plugin into data/snapper-mcp-local-plugin/...)
	$(VENV_PY) scripts/render_local_plugin.py

mcp-pat:
	$(info Minting MCP access token (admin creds from seed: data/ -> proprietary/ -> bundled OSS; mcp profile -> dev fallback)...)
	$(PYRUN) snapper dev-mint-pat

py-refresh:
	$(info Upgrading local Poetry tool to the newest release at least 2 days old...)
	$(PYRUN) pip install --upgrade --uploaded-prior-to P2D poetry
	$(info Clearing Poetry cache...)
	-$(PYRUN) poetry cache clear --all -n .
	$(info Bumping Python constraints and the lock to releases at least 2 days old...)
	$(PYRUN) scripts.refresh_python_deps
	$(PYRUN) poetry install --with dev --with cloud
	$(info Python dependencies refreshed!)

mcp-refresh:
	$(info Refreshing snapper-mcp dependencies...)
	$(VENV_PY) -m scripts.mcp_refresh

actions-refresh:
	$(info Refreshing GitHub Actions versions across parent + submodule workflows...)
	$(VENV_PY) -m scripts.refresh_github_actions

refresh: py-refresh ui-refresh mcp-refresh actions-refresh pre-refresh
	$(info All dependencies refreshed!)

sync-gitlinks:
	$(VENV_PY) scripts/sync_submodule_gitlinks.py $(SYNC_GITLINKS_ARGS)

sync-docker-tool-pins:
	$(VENV_PY) -m scripts.update_tool_pins

update: refresh sync-docker-tool-pins
	$(info All dependencies and Docker build-tool pins refreshed!)

pre-refresh:
	$(info Synchronizing pre-commit hook versions from pyproject.toml...)
	$(VENV_PY) -m scripts.sync_precommit
	$(info Pre-commit hooks refreshed!)

fmt:
	$(PYRUN) ruff check --config pyproject.toml $(PY_DIRS)
	$(PYRUN) black --check $(PY_DIRS)
	$(PYRUN) isort --check-only $(PY_DIRS)

fmt-fix:
	$(PYRUN) ruff check --config pyproject.toml --fix-only $(PY_DIRS)
	$(PYRUN) isort $(PY_DIRS)
	$(PYRUN) black $(PY_DIRS)

lint: check-complexity-ratchet
	$(PYRUN) ruff check --config pyproject.toml $(PY_DIRS)

lint-fix:
	$(PYRUN) ruff check --config pyproject.toml --fix $(PY_DIRS)

typecheck:
	$(PYRUN) mypy $(PY_DIRS)

override TEST_DB_FILE := ./data/dev.db
TEST_DB_URL ?= sqlite+aiosqlite:///$(TEST_DB_FILE)
override TEST_DB_PREREQUISITE :=

ifneq ($(filter sqlite%,$(TEST_DB_URL)),)
  override TEST_DB_PREREQUISITE := $(TEST_DB_FILE)
endif

ifeq ($(OS),Windows_NT)
  WITH_TEST_DB := set "DB_URL=$(TEST_DB_URL)"&&
else
  WITH_TEST_DB := DB_URL="$(TEST_DB_URL)"
endif

# The helper owns the literal destructive target, lock, staging, validation,
# and atomic publish. The force prerequisite rebuilds SQLite for every test or
# coverage invocation. PostgreSQL overrides have no local fixture prerequisite.
_force-test-db:
	@:

$(TEST_DB_FILE): _force-test-db
	@echo "Bootstrapping local SQLite test fixture at $(TEST_DB_FILE)..."
	@$(VENV_PY) scripts/rebuild_test_db.py

migrate-dev-sqlite: $(TEST_DB_FILE)

test: $(TEST_DB_PREREQUISITE)
	$(WITH_TEST_DB) $(PYRUN) pytest $(PYTEST_PARALLEL) $(PYTEST_TIMEOUT) --max-worker-restart=0

test-serial: $(TEST_DB_PREREQUISITE)
	$(WITH_TEST_DB) $(PYRUN) pytest $(PYTEST_TIMEOUT)

test-integration: $(TEST_DB_PREREQUISITE)
	$(WITH_TEST_DB) $(PYRUN) pytest tests/integration/ -v -m integration --timeout=120

test-coordinators: $(TEST_DB_PREREQUISITE)
	$(WITH_TEST_DB) $(PYRUN) pytest tests/integration/test_short_selling_e2e.py tests/integration/test_multi_instance_partitioning.py -v -m integration --timeout=120

# PostgreSQL cases that the default suite skips. Needs a scratch database at the current migration head.
test-pg-witness: $(TEST_DB_PREREQUISITE)
	$(if $(filter postgresql%_witness postgresql%_scratch,$(SNAPPER_PG_WITNESS_URL)),,$(error Set SNAPPER_PG_WITNESS_URL to a migrated scratch PostgreSQL database whose name ends in _witness or _scratch))
	$(WITH_TEST_DB) $(PYRUN) pytest -rs --timeout=120 tests/application/futures_keeper/test_database.py tests/application/futures_keeper/test_two_loops.py tests/data/test_futures_keeper_loss_store.py tests/application/portfolio/test_futures_reconciliation_keeper_records.py tests/application/trade/live_loss/test_live_loss_admin.py tests/application/trade/test_live_wallet_admission.py tests/application/trade/test_lost_answer_guard.py tests/application/trade/test_outbox_wallet_expiry.py tests/application/trade/test_unsent_kraken_order_rejection.py tests/application/trade/test_unsent_wallet_reservation_recovery.py tests/data/test_0084_live_loss_halt.py tests/data/test_0088_futures_keeper_records.py tests/data/test_0089_order_proposals.py tests/data/test_apns_admission_pg_witness.py tests/data/test_futures_target_keeper_store.py tests/data/test_order_proposal_store.py tests/server/test_pnl_read_guard.py

cov: $(TEST_DB_PREREQUISITE)
	$(WITH_TEST_DB) $(PYRUN) pytest $(PYTEST_PARALLEL) --cov $(PYTEST_TIMEOUT) --max-worker-restart=0

cov-serial: $(TEST_DB_PREREQUISITE)
	$(WITH_TEST_DB) $(PYRUN) pytest --cov $(PYTEST_TIMEOUT)

COVERAGE_XML_SCRIPT := \
	from coverage import Coverage; \
	from coverage.results import should_fail_under; \
	report = Coverage(); \
	report.set_option('run:source', ['.']); \
	report.load(); \
	total = report.xml_report(outfile='coverage.xml'); \
	minimum = report.get_option('report:fail_under'); \
	precision = report.get_option('report:precision'); \
	raise SystemExit(2 if should_fail_under(total, minimum, precision) else 0)

cov-xml:
	$(VENV_PY) -c "$(COVERAGE_XML_SCRIPT)"

check: fmt lint typecheck check-docstrings check-no-comments check-main-guard check-init-files check-temporal-mutations check-vendor-neutral check-pydantic-routes check-egress-compose check-delegate-boundary check-read-visibility-boundary

fix: fmt-fix lint-fix move-imports

check-all: check ui-check ui-check-types bridge-check check-exclusions cov ui-cov
	$(info All quality checks passed [backend + frontend + mcp bridge + type drift + 100% coverage TDD])

fix-all: fix ui-fix
	$(info All quality fixes applied [backend + frontend])

check-exclusions:
	$(VENV_PY) scripts/check_coverage_exclusions.py --strict

check-complexity-ratchet:
	$(VENV_PY) scripts/check_complexity_ratchet.py

check-docstrings:
	$(VENV_PY) scripts/check_docstrings.py --strict --verbose --enforce-bdd --enforce-google-sections

check-no-comments:
	$(VENV_PY) scripts/check_no_comments.py --strict

check-egress-compose:
	$(VENV_PY) scripts/check_egress_compose.py

check-main-guard:
	$(VENV_PY) scripts/check_main_guard.py --strict

check-delegate-boundary:
	$(VENV_PY) scripts/check_delegate_boundary.py --strict

check-read-visibility-boundary:
	$(VENV_PY) scripts/check_read_visibility_boundary.py --strict

check-init-files:
	$(VENV_PY) scripts/check_init_files.py --strict

check-temporal-mutations:
	$(VENV_PY) scripts/check_temporal_mutations.py --strict

check-vendor-neutral:
	$(VENV_PY) scripts/check_vendor_neutral.py --strict

check-pydantic-routes:
	$(VENV_PY) scripts/check_pydantic_routes.py --strict

move-imports:
	$(VENV_PY) scripts/move_imports_to_top.py $(PY_DIRS)
	$(info Imports moved to top of files)

run-server:
	$(PYRUN) snapper server --host 0.0.0.0

UAT_ENV ?= .env.uat

uat-db-up:
	docker compose --profile dev up -d postgres
	@bash -c 'set -a; [ -f $(UAT_ENV) ] && . ./$(UAT_ENV); set +a; \
		for i in $$(seq 1 60); do docker compose --profile dev exec -T postgres pg_isready -U snapper >/dev/null 2>&1 && break; sleep 1; done; \
		db="$${DB_URL##*/}"; db="$${db%%\?*}"; \
		docker compose --profile dev exec -T postgres createdb -U snapper "$$db" 2>/dev/null && echo "created db $$db" || echo "db $$db already exists"'

uat-db-schema:
	@bash -c 'set -a; [ -f $(UAT_ENV) ] && . ./$(UAT_ENV); set +a; \
		$(PYRUN) snapper db-init && $(PYRUN) snapper db-seed --profile dev'

uat-db-refresh:
	@bash -c 'set -a; [ -f $(UAT_ENV) ] && . ./$(UAT_ENV); set +a; \
		$(VENV_PY) proprietary/scripts/uat_refresh_db.py'

uat-setup: uat-db-up uat-db-schema uat-db-refresh

run-server-uat:
	$(info Starting UAT backend against $(UAT_ENV)...)
	$(info Backend API: http://localhost:8000/api)
	@bash -c 'set -a; [ -f $(UAT_ENV) ] && . ./$(UAT_ENV); set +a; \
		$(PYRUN) snapper server --host 0.0.0.0'

run-uat: run-server-uat

dev-uat:
	$(info Starting UAT backend + frontend in parallel...)
	$(info Frontend URL: http://localhost:3000/)
	$(info Backend API:  http://localhost:8000/api  [env: $(UAT_ENV)])
	$(info API proxy:    http://localhost:3000/api -> http://localhost:8000/api)
	$(info Logs: data/log/snapper-uat/snapper.log)
	$(info Press Ctrl-C to stop both processes.)
	@mkdir -p data/log/snapper-uat
	@bash -c 'set -m; trap "kill 0 2>/dev/null; exit" SIGINT SIGTERM EXIT; \
		(set -a; [ -f $(UAT_ENV) ] && . ./$(UAT_ENV); set +a; \
			$(PYRUN) snapper server --host 0.0.0.0 2>&1 \
			| sed -u "s/\x1b\[[0-9;]*m//g" \
			| awk "{print \"[backend]  \" \$$0; fflush()}" \
			| tee data/log/snapper-uat/snapper.log) & \
		(cd $(UI_DIR) && pnpm dev 2>&1 \
			| awk "{print \"[frontend] \" \$$0; fflush()}") & \
		wait'

dev-backend:
	$(info Starting backend with hot reload...)
	$(info Backend API: http://localhost:8000/api)
	$(info WebSocket: ws://localhost:8000/api/ws)
	$(info Backend log: data/log/snapper/snapper.log)
	@mkdir -p data/log/snapper
	@bash -c '$(PYRUN) snapper server --host 0.0.0.0 --reload 2>&1 | sed -u "s/\x1b\[[0-9;]*m//g" | tee data/log/snapper/snapper.log'

dev-notify:
	$(info Starting iOS Push Foundation sidecar (ZMQ alerts -> APNs)...)
	$(info Topic + APNs creds read from settings cache (apns_*).)
	$(info Sidecar log: data/log/snapper-notify/snapper-notify.log)
	@mkdir -p data/log/snapper-notify
	@bash -c '$(PYRUN) snapper notify 2>&1 | sed -u "s/\x1b\[[0-9;]*m//g" | tee data/log/snapper-notify/snapper-notify.log'

dev-all:
	$(info Starting backend + notify sidecar in parallel...)
	$(info Backend API: http://localhost:8000/api)
	$(info WebSocket: ws://localhost:8000/api/ws)
	$(info Notify sidecar fans out alerts.* -> APNs.)
	$(info Logs: data/log/snapper/snapper.log + data/log/snapper-notify/snapper-notify.log)
	$(info Press Ctrl-C to stop both processes.)
	@mkdir -p data/log/snapper data/log/snapper-notify
	@bash -c 'set -m; trap "kill 0 2>/dev/null; exit" SIGINT SIGTERM EXIT; \
		($(PYRUN) snapper server --host 0.0.0.0 --reload 2>&1 \
			| sed -u "s/\x1b\[[0-9;]*m//g" \
			| awk "{print \"[backend] \" \$$0; fflush()}" \
			| tee data/log/snapper/snapper.log) & \
		($(PYRUN) snapper notify 2>&1 \
			| sed -u "s/\x1b\[[0-9;]*m//g" \
			| awk "{print \"[notify]  \" \$$0; fflush()}" \
			| tee data/log/snapper-notify/snapper-notify.log) & \
		wait'

dev-frontend:
	$(info Starting frontend dev server...)
	$(info Frontend URL: http://localhost:3000/)
	$(info API proxy: http://localhost:3000/api -> http://localhost:8000/api)
	$(PNPM) dev --host 0.0.0.0

run-static:
	$(PYRUN) snapper update-kraken-symbols --force
	$(PYRUN) snapper update-kraken-futures-symbols --force
	$(PYRUN) snapper update-kraken-equities-symbols --force
	$(PYRUN) snapper update-walutomat-symbols --force
	$(PYRUN) snapper update-polygon-symbols --force || true
	$(PYRUN) snapper update-underlyings

research-market-snapshots:
	@echo "WARNING: Polls the whole market for research only."
	$(PYRUN) snapper update-kraken-market-snapshot
	$(PYRUN) snapper update-kraken-futures-market-snapshot
	$(PYRUN) snapper update-kraken-equities-market-snapshot
	$(PYRUN) snapper update-walutomat-market-snapshot

reconcile-aliases:
	$(PYRUN) snapper reconcile-symbol-aliases --exchange all

run-polygon-aggregates:
	$(PYRUN) snapper polygon-backfill-aggregates -d 32
	$(PYRUN) snapper polygon-backfill-aggregates -d 730

run-polygon-load:
	$(PYRUN) snapper polygon-load-csv --all -t minute

run-polygon: run-polygon-aggregates run-polygon-load

run-polygon-grouped:
	$(PYRUN) snapper polygon-backfill-grouped -m crypto -d 729
	$(PYRUN) snapper polygon-backfill-grouped -m stocks -l us -d 729
	$(PYRUN) snapper polygon-backfill-grouped -m fx -d 729

run-polygon-grouped-candles:
	$(PYRUN) snapper polygon-load-grouped-candles --exchange $(EXCHANGE) --cut-date $(CUT_DATE)

backfill-kraken-equities-candles:
	$(PYRUN) snapper kraken-equities-backfill-candles -t 1h -d 30

run-broker:
	$(PYRUN) snapper broker

run-feed:
	$(PYRUN) snapper feed --symbols BTC-USD,ETH-USD

.PHONY: stress-equities
STRESS_ARGS ?= --sweep 1000,3000,6000 --segment 12 --writer-latency-ms 10 --symbols 50
stress-equities:
	PYTHONPATH=src:proprietary/src $(VENV_PY) proprietary/spikes/nyse_stress_harness.py $(STRESS_ARGS)

run-executor:
	$(PYRUN) snapper executor

run-trader-zmq:
	$(PYRUN) snapper trade-zmq

zmq-logger:
	$(PYRUN) snapper zmq-logger --payload --max-length 500

migrate-dev:
	$(PYRUN) snapper db-init
	$(PYRUN) snapper db-seed --profile dev

migrate-prod:
	$(PYRUN) snapper db-init
	$(PYRUN) snapper db-seed --profile prod

ui-setup:
	@corepack --version >$(DEVNULL) 2>&1 || (echo "Error: corepack not found. Run 'make system-deps' first." && exit 1)
	$(PNPM) install --frozen-lockfile

ui-refresh:
	$(PYTHON) -m scripts.ui_refresh

ui-dev:
	$(PNPM) dev

ui-build:
	$(PNPM) build

ui-typecheck:
	$(PNPM) typecheck

ui-lint:
	$(PNPM) lint

ui-lint-fix:
	$(PNPM) lint:fix

ui-format:
	$(PNPM) format:check

ui-format-fix:
	$(PNPM) format

ui-i18n-check:
	$(PNPM) check:i18n

ui-i18n-check-alerts:
	$(VENV_PY) scripts/port_ios_alert_catalog.py --check

ui-i18n-check-market:
	$(VENV_PY) scripts/port_market_catalog.py --check

ui-check: ui-lint ui-format ui-dead-code ui-typecheck ui-i18n-check ui-i18n-check-alerts ui-i18n-check-market
	$(info UI quality checks passed [lint + format + dead code + typecheck + i18n + alerts + market])

ui-fix: ui-lint-fix ui-format-fix ui-dead-code-fix
	$(info UI quality fixes applied [lint + format + dead code])

ui-dead-code:
	$(PNPM) dead-code

ui-dead-code-fix:
	$(PNPM) dead-code:fix

ui-gen-api-types:
	$(info Generating TypeScript types from OpenAPI schema...)
	$(info Exporting OpenAPI schema from FastAPI...)
	$(GENSCRIPT) --openapi
	$(PNPM) gen:api-types:from-monorepo
	$(GENSCRIPT) --postprocess-openapi-types
	$(PRETTIER) src/types/api.generated.ts
	$(info Generated frontend/src/types/api.generated.ts)

ui-gen-ws-types:
	$(info Generating TypeScript types from WebSocket schemas...)
	$(GENSCRIPT) --export
	$(PNPM) gen:ws-types:from-monorepo
	$(GENSCRIPT) --strip-eslint-disable
	$(PRETTIER) src/types/ws.generated.ts
	$(info Generated frontend/src/types/ws.generated.ts)

ui-gen-zod:
	$(info Generating Zod schemas from WebSocket JSON Schema...)
	$(GENSCRIPT) --frontend-ws
	$(PRETTIER) src/lib/schemas/ws.generated.zod.ts src/lib/schemas/shared.generated.zod.ts
	$(info Generated frontend/src/lib/schemas/ws.generated.zod.ts)

ui-gen-api-zod:
	$(info Generating Zod schemas from OpenAPI schema...)
	$(GENSCRIPT) --frontend-api
	$(PRETTIER) src/lib/schemas/api.generated.zod.ts src/lib/schemas/shared.generated.zod.ts
	$(info Generated frontend/src/lib/schemas/api.generated.zod.ts)

ui-gen-entities:
	$(info Generating entity types...)
	$(GENSCRIPT) --entities
	$(PRETTIER) src/types/entities.generated.ts
	$(info Generated frontend/src/types/entities.generated.ts)

ui-gen-permissions:
	$(info Generating permissions types...)
	$(GENSCRIPT) --permissions
	$(PRETTIER) src/types/permissions.generated.ts
	$(info Generated frontend/src/types/permissions.generated.ts)

ui-gen-types: ui-gen-api-types ui-gen-ws-types ui-gen-zod ui-gen-api-zod ui-gen-entities ui-gen-permissions
	$(info All types generated successfully)

ui-check-types:
	$(info Checking for type drift [non-destructive]...)
	@$(VENV_PY) scripts/check_type_drift.py

ui-test:
	$(PNPM) test:run

ui-test-serial:
	$(PNPM) test:run:serial

ui-cov:
	$(PNPM) test:coverage

ui-cov-serial:
	$(PNPM) test:coverage:serial

ts-bridge:
	$(info Regenerating bridge wire-contract types into the working tree...)
	$(GENSCRIPT) --bridge
	$(info Generated integrations/snapper-mcp/src/generated/wire-contract.ts)

bridge-regen: ts-bridge
	$(info Running bridge stack against freshly-regenerated working tree...)
	cd integrations/snapper-mcp && npm ci && npm run typecheck && npm run lint && $(BRIDGE_TEST) && npm run stdout-gate

bridge-check:
	$(info Verifying bridge wire-contract working-tree file is consistent with current backend schemas...)
	@$(VENV_PY) -m scripts.bridge_check.check_drift
	@$(VENV_PY) -m scripts.bridge_check.check_oss_prose
	cd integrations/snapper-mcp && npm ci && npm run typecheck && npm run lint && $(BRIDGE_TEST) && npm run stdout-gate

docs-pdf:
	$(VENV_PY) scripts/build_docs_pdf.py
	$(info Generated frontend/public/snapper.pdf)

sonar-report:
	$(info Fetching the latest SonarCloud analysis into reports/ (needs SONAR_TOKEN)...)
	$(VENV_PY) scripts/sonar_report.py

android-check:
	$(MAKE) -C android check

android-build:
	$(MAKE) -C android build

ios-gen-types:
	$(info Generating Swift types from backend schemas...)
	$(GENSCRIPT) --openapi --export --ios
	$(info Generated iOS types in ios/Snapper/Models/Generated/)
	$(info Commit + push from inside the ios submodule, then bump the parent pointer.)

gen-backend-i18n-catalog:
	$(info Generating backend i18n catalog JSONs from iOS xcstrings...)
	$(VENV_PY) scripts/gen_backend_i18n_catalog.py
	$(info Generated backend catalogs in src/snapper/i18n/catalogs/)

ios-i18n-check:
	$(MAKE) -C ios ios-i18n-check

DOCKER_PROD_UID := 888
ifeq ($(OS),Windows_NT)
  DOCKER_DEV_UID := $(DOCKER_PROD_UID)
else
  DOCKER_DEV_UID := $(shell id -u)
  ifeq ($(DOCKER_DEV_UID),0)
    DOCKER_DEV_UID := $(DOCKER_PROD_UID)
  endif
endif

docker-build-dev:
	docker build --build-arg UID=$(DOCKER_DEV_UID) --target runtime $(IMAGE_BUILD_ARGS) .
	docker image prune -f

docker-build-prod:
	docker build --pull --build-arg UID=$(DOCKER_PROD_UID) --target runtime $(IMAGE_BUILD_ARGS) .
	docker image prune -f

docker-migrate-dev:
	$(DOCKER_SEED) --profile dev --check
	$(DOCKER_RUN) db-init
	$(DOCKER_SEED) --profile dev

docker-release-preflight:
	$(DOCKER_RELEASE_PREFLIGHT)

docker-upgrade-prod: docker-release-preflight
	$(DOCKER_RELEASE_RUN) db-init

docker-migrate-prod:
	$(DOCKER_RELEASE_PREFLIGHT) --seed-dir "$(PROD_SEED_SOURCE)"
	$(DOCKER_RELEASE_SEED) --profile prod --check
	$(DOCKER_RELEASE_RUN) db-init
	$(DOCKER_RELEASE_SEED) --profile prod

docker-push:
	$(if $(IMAGE_TAGS_AGREE),,$(error $(IMAGE_NAME):$(IMAGE_COMMIT_TAG) and $(IMAGE_NAME):$(IMAGE_TAG) are not the same local image. Build this commit first))
	docker push $(IMAGE_NAME):$(IMAGE_COMMIT_TAG)
	docker push $(IMAGE_NAME):$(IMAGE_TAG)

docker-run:
	docker compose up -d

docker-run-static:
	$(DOCKER_RUN) update-kraken-symbols --force
	$(DOCKER_RUN) update-kraken-futures-symbols --force
	$(DOCKER_RUN) update-kraken-equities-symbols --force
	$(DOCKER_RUN) update-walutomat-symbols --force
	$(DOCKER_RUN) update-polygon-symbols --force || true
	$(DOCKER_RUN) update-underlyings

docker-research-market-snapshots:
	@echo "WARNING: Polls the whole market for research only."
	$(DOCKER_RUN) update-kraken-market-snapshot
	$(DOCKER_RUN) update-kraken-futures-market-snapshot
	$(DOCKER_RUN) update-kraken-equities-market-snapshot
	$(DOCKER_RUN) update-walutomat-market-snapshot

docker-reconcile-aliases:
	$(DOCKER_RUN) reconcile-symbol-aliases --exchange all

docker-polygon-aggregates:
	$(DOCKER_RUN) polygon-backfill-aggregates -d 32
	$(DOCKER_RUN) polygon-backfill-aggregates -d 730

docker-polygon-load:
	$(DOCKER_RUN) polygon-load-csv --all -t minute

docker-polygon: docker-polygon-aggregates docker-polygon-load

docker-polygon-grouped:
	$(DOCKER_RUN) polygon-backfill-grouped -m crypto -d 729
	$(DOCKER_RUN) polygon-backfill-grouped -m stocks -l us -d 729
	$(DOCKER_RUN) polygon-backfill-grouped -m fx -d 729

docker-stop:
	-docker compose down
	$(info Containers stopped)

restart-frontend:
	$(info Recreating Caddy sidecar (snapper-web) using current image...)
	docker compose up -d --no-deps --force-recreate snapper-web

restart-backend:
	$(info Recreating backend (snapper) using current image...)
	docker compose up -d --no-deps --force-recreate snapper

restart-all:
	$(info Recreating full stack using current image...)
	docker compose up -d --force-recreate

server-check:
	@$(VENV_PY) scripts/server_check.py

clean:
	$(PYTHON) scripts/clean.py
