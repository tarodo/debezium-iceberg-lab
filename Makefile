COMPOSE = docker compose
PROFILES_ALL = --profile core --profile risingwave --profile analysis --profile observability

.PHONY: env up-core up-analysis up-obs up-all up-risingwave rw-sql logs-risingwave \
        ps logs-debezium verify maintain verify-unit down clean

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

# ---- risingwave lab ----
up-risingwave: env
	$(COMPOSE) --profile risingwave up -d --build
	@echo 'now apply risingwave/setup.sql: make rw-sql'

rw-sql:
	$(COMPOSE) exec -T postgres-meta psql -h risingwave -p 4566 -U root -d dev -v ON_ERROR_STOP=1 < risingwave/setup.sql

logs-risingwave:
	$(COMPOSE) logs -f risingwave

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
