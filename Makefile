COMPOSE = docker compose
PROFILES_ALL = --profile core --profile flinkcdc --profile analysis --profile observability

.PHONY: env up-core up-analysis up-obs up-all ps logs-debezium verify maintain verify-unit down clean \
        up-flinkcdc logs-flinkcdc logs-flink flink-ui cdc-count cdc-summary-check cdc-freshness \
        cdc-checkpoints cdc-slots cdc-cancel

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

# ---- lab: Flink CDC -> Iceberg reference sink (branch flink-cdc) ----

up-flinkcdc: env
	$(COMPOSE) --profile flinkcdc up -d --build

logs-flinkcdc:
	$(COMPOSE) logs -f flinkcdc-submitter

logs-flink:
	$(COMPOSE) logs -f flink-jobmanager flink-taskmanager

flink-ui:
	@echo 'http://localhost:8081'

cdc-cancel:
	@for id in $$(curl -sf http://localhost:8081/jobs | tr '{},' '\n' | grep -B1 '"status":"RUNNING"' | grep '"id"' | cut -d'"' -f4); do \
	  echo "cancelling $$id"; curl -s -X PATCH "http://localhost:8081/jobs/$$id?mode=cancel" >/dev/null; \
	done

# Checkpoint cost — this tool's own price-list line, measurement 7.
cdc-checkpoints:
	@curl -sf http://localhost:8081/jobs | tr '{},' '\n' | grep -B1 '"status":"RUNNING"' | grep '"id"' | cut -d'"' -f4 | \
	  while read id; do curl -sf "http://localhost:8081/jobs/$$id/checkpoints" | python3 -m json.tool; done

cdc-slots:
	@$(COMPOSE) exec -T postgres-source psql -U postgres -c \
	  "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS restart_lag, age(catalog_xmin) AS xmin_age FROM pg_replication_slots ORDER BY slot_name;"

# ---- measurement instruments (shared with flink-maintenance, unchanged) ----
# Every delete-file count in the note comes from these, and they read manifests.

cdc-count: env
	$(COMPOSE) run --rm verify python delete_files.py count $(T)

cdc-summary-check: env
	$(COMPOSE) run --rm verify python delete_files.py summary-vs-manifest $(T)

cdc-freshness: env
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
