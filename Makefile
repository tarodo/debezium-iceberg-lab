COMPOSE = docker compose
PROFILES_ALL = --profile core --profile maint --profile analysis --profile observability

.PHONY: env up-core up-analysis up-obs up-all ps logs-debezium verify maintain verify-unit down clean \
        up-maint rw-sql logs-maint logs-flink maint-count maint-curve maint-freshness \
        maint-summary-check maint-submit maint-cancel flink-ui

env:
	@test -f .env || cp .env.example .env

up-core: env
	$(COMPOSE) --profile core up -d --build

up-analysis: env
	$(COMPOSE) --profile core --profile analysis up -d --build

up-obs: env
	$(COMPOSE) --profile core --profile observability up -d --build

up-all: env
	$(COMPOSE) $(PROFILES_ALL) up -d --build

ps:
	$(COMPOSE) $(PROFILES_ALL) --profile verify ps

logs-debezium:
	$(COMPOSE) logs -f debezium

# ---- lab: Iceberg TableMaintenance (branch flink-maintenance) ----
# The writer is RisingWave and the maintenance job runs beside it. No transport
# is added here; the tables under test are the ones the other tools wrote.

up-maint: env
	$(COMPOSE) --profile maint up -d --build
	@echo 'writer not configured yet — apply the sinks with: make rw-sql'

rw-sql:
	$(COMPOSE) exec -T postgres-meta psql -h risingwave -p 4566 -U root -d dev -v ON_ERROR_STOP=1 < risingwave/setup.sql

logs-maint:
	$(COMPOSE) logs -f flink-maintenance

logs-flink:
	$(COMPOSE) logs -f flink-jobmanager flink-taskmanager

flink-ui:
	@echo 'http://localhost:8081'

# Submit a one-off maintenance run over an arbitrary table without editing the
# compose file:  make maint-submit NS=ingestr TBL=customers MAINT_REWRITE_ALL=true
maint-submit: env
	MAINT_NAMESPACE=$(NS) MAINT_TABLE=$(TBL) MAINT_SUBMIT_ONLY=true MAINT_ALLOW_CONCURRENT=true \
	$(COMPOSE) --profile maint run --rm flink-maintenance

# First-hour check #2: build the smallest V3 table carrying a deletion vector,
# then read it with the same PyIceberg lab 1 raises on. Settles with output
# whether the fix works or relocates the problem.
dv-probe: env
	$(COMPOSE) exec -T flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/jobs/dv-probe.sql

dv-read: env
	$(COMPOSE) run --rm verify python delete_files.py count dvprobe.dv

maint-cancel:
	@for id in $$(curl -sf http://localhost:8081/jobs | tr '{},' '\n' | grep -B1 '"status":"RUNNING"' | grep '"id"' | cut -d'"' -f4); do \
	  echo "cancelling $$id"; curl -s -X PATCH "http://localhost:8081/jobs/$$id?mode=cancel" >/dev/null; \
	done

# ---- measurement instruments ----
# Every delete-file count in the note comes from these, and they read manifests.

maint-count: env
	$(COMPOSE) run --rm verify python delete_files.py count $(T)

maint-summary-check: env
	$(COMPOSE) run --rm verify python delete_files.py summary-vs-manifest $(T)

maint-curve: env
	$(COMPOSE) run --rm verify python delete_files.py curve $(T) --minutes $(or $(MINUTES),18) --interval $(or $(INTERVAL),30)

maint-freshness: env
	$(COMPOSE) run --rm verify python freshness.py both $(T) --minutes $(or $(MINUTES),10)

verify: env
	$(COMPOSE) run --build --rm verify

maintain: env
	$(COMPOSE) run --build --rm verify python maintenance.py

verify-unit: env
	$(COMPOSE) run --build --rm verify pytest -q tests/test_checks_unit.py \
	    tests/test_delete_files_unit.py tests/test_freshness_unit.py \
	    tests/test_operations_unit.py

down:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down

clean:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down -v
