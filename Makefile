COMPOSE = docker compose
PROFILES_ALL = --profile core --profile flinkcdc --profile analysis --profile observability --profile olake

.PHONY: env up-core up-analysis up-obs up-all ps logs-debezium verify maintain verify-unit down clean \
        up-flinkcdc logs-flinkcdc logs-flink flink-ui cdc-count cdc-summary-check cdc-freshness \
        cdc-checkpoints cdc-slots cdc-cancel cdc-watch cdc-outage cdc-rows \
        up-olake olake-discover olake-sync olake-rows olake-slots olake-watch olake-summarize olake-state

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

# ---- source-survival, Flink CDC cell: checkpoints and slots on one clock ----
# SURVIVAL_DSN defaults to postgres-survival, the instance the cell ran on.
SURVIVAL_DSN ?= postgresql://$(or $(SOURCE_PG_USER),postgres):$(or $(SOURCE_PG_PASSWORD),postgres)@postgres-survival:5432/postgres

cdc-watch: env
	$(COMPOSE) run --rm -v $(PWD)/docs/notes/data:/out verify python cdc_watch.py --dsn "$(SURVIVAL_DSN)" \
	  watch --minutes $(or $(MINUTES),10) --interval $(or $(INTERVAL),10) $(if $(OUT),--out /out/$(OUT),)

# one outage cell: make cdc-outage SERVICE=lakekeeper DOWN=10 AFTER=4 OUT=docs/notes/data/<dir>/<prefix>
cdc-outage:
	SURVIVAL_DSN="$(SURVIVAL_DSN)" ./flink-cdc/outage-cell.sh $(or $(SERVICE),lakekeeper) $(or $(DOWN),10) $(or $(AFTER),4) $(OUT)

cdc-rows: env
	$(COMPOSE) run --rm verify python cdc_rows.py --dsn "$(SURVIVAL_DSN)" --db $(or $(DB),flinkcdc_survival)

# ---- lab: OLake -> Iceberg (branch olake) ----
# OLake is one-shot: `run`, never `up`. up-olake brings up the infrastructure
# only; the CLI itself lives in the `olake-run` profile, which `run` enables.
OLAKE_DSN ?= postgresql://$(or $(SOURCE_PG_USER),postgres):$(or $(SOURCE_PG_PASSWORD),postgres)@postgres-source:5432/postgres

up-olake: env
	$(COMPOSE) --profile olake up -d --build

olake-discover: env
	$(COMPOSE) run --rm olake discover --config /mnt/config/source.json

olake-sync: env
	./olake/run-sync.sh $(or $(TAG),manual)

# cdc_rows.py already maps exactly these four lake tables to their source tables
# and keys, so it works against the OLake database unchanged. `dup` is lake rows
# minus distinct keys — the reconcile-by-key column measurements 4 and 5 quote.
olake-rows: env
	$(COMPOSE) run --rm verify python cdc_rows.py --dsn "$(OLAKE_DSN)" --db $(or $(DB),olake) \
	  $(if $(DELETED_COLUMN),--deleted-column $(DELETED_COLUMN),)

olake-slots:
	@$(COMPOSE) exec -T postgres-source psql -U postgres -c \
	  "SELECT slot_name, active, wal_status, invalidation_reason, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS restart_lag, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS flush_lag, age(catalog_xmin) AS xmin_age FROM pg_replication_slots ORDER BY slot_name;"

olake-watch: env
	$(COMPOSE) run --rm -v $(PWD)/docs/notes/data:/out olake-verify python olake_watch.py --dsn "$(OLAKE_DSN)" \
	  watch --minutes $(or $(MINUTES),30) --interval $(or $(INTERVAL),5) \
	  --state /mnt/config/state.json $(if $(OUT),--out /out/$(OUT),)

olake-summarize: env
	$(COMPOSE) run --rm -v $(PWD)/docs/notes/data:/out olake-verify python olake_watch.py \
	  summarize /out/$(F) --slot $(or $(SLOT),olake_slot)

# STATE is a parameter from the start: the survival arm has its own state file
# (state-survival.json), and task 9 runs this same target against it.
olake-state: env
	$(COMPOSE) run --rm olake-verify python olake_state.py --db $(or $(DB),olake) \
	  --state /mnt/config/$(or $(STATE),state.json) $(if $(RAW),--raw,)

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
	    tests/test_operations_unit.py tests/test_survival_watch_unit.py \
	    tests/test_xmin_rate_unit.py tests/test_cdc_watch_unit.py \
	    tests/test_olake_watch_unit.py tests/test_olake_state_unit.py

down:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down

clean:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down -v
