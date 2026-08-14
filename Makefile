COMPOSE = docker compose
PROFILES_ALL = --profile core --profile dlt --profile analysis --profile observability

.PHONY: env up-core up-analysis up-obs up-all up-dlt up-dlt-cursor logs-dlt \
        ps logs-debezium verify verify-dlt maintain verify-unit down clean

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

# ---- dlt lab ----
# Two modes, one library. They write to different datasets because they are
# different answers to the same question and must be readable side by side.
DLT_DQ = DQ_IDENT_TEMPLATE='{ns}.{table}' DQ_OFFSETS_IN_ICEBERG=0

up-dlt: env
	$(COMPOSE) --profile dlt up -d --build

up-dlt-cursor: env
	DLT_MODE=cursor $(COMPOSE) --profile dlt up -d --build

logs-dlt:
	$(COMPOSE) logs -f dlt-runner

verify-dlt: env
	DQ_ICEBERG_NAMESPACE=$${DQ_ICEBERG_NAMESPACE:-dlt_repl} $(DLT_DQ) \
	$(COMPOSE) run --build --rm verify

verify: env
	$(COMPOSE) run --build --rm verify

maintain: env
	$(COMPOSE) run --build --rm verify python maintenance.py

verify-unit: env
	$(COMPOSE) run --build --rm verify pytest -q tests/test_checks_unit.py

down:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down

clean:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down -v
