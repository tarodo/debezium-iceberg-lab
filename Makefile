COMPOSE = docker compose
# every profile, used by ps/down/clean so neither chain is ever left running
PROFILES_ALL = --profile core --profile fluss --profile analysis --profile observability

# Lab 1 (legacy): postgres -> debezium server -> memiiso iceberg sink -> iceberg
# Lab 2 (fluss):  postgres -> debezium server -> fluss -> tiering -> iceberg
# The two chains are mutually exclusive: they share the source, the catalog and
# the object store, and running both at once invalidates every comparison.
# up-core/up-all keep meaning "lab 1" on purpose — docs/notes/* spell those
# commands out verbatim, and silently repointing them would break three
# executed walkthroughs.

.PHONY: env up-core up-legacy up-analysis up-obs up-all \
        up-fluss up-fluss-obs up-fluss-all \
        ps logs-debezium logs-fluss verify verify-fluss maintain verify-unit down clean

env:
	@test -f .env || cp .env.example .env

# ---- lab 1: legacy chain ----
up-core: env
	$(COMPOSE) --profile core up -d --build

up-legacy: up-core

up-analysis: env
	$(COMPOSE) --profile core --profile analysis up -d --build

up-obs: env
	$(COMPOSE) --profile core --profile observability up -d --build

up-all: env
	$(COMPOSE) --profile core --profile analysis --profile observability up -d --build

# ---- lab 2: fluss chain ----
up-fluss: env
	$(COMPOSE) --profile fluss up -d --build

up-fluss-obs: env
	DQ_ICEBERG_NAMESPACE=$${DQ_ICEBERG_NAMESPACE:-fluss} \
	$(COMPOSE) --profile fluss --profile observability up -d --build

up-fluss-all: env
	DQ_ICEBERG_NAMESPACE=$${DQ_ICEBERG_NAMESPACE:-fluss} \
	$(COMPOSE) --profile fluss --profile analysis --profile observability up -d --build

ps:
	$(COMPOSE) $(PROFILES_ALL) --profile verify ps

logs-debezium:
	$(COMPOSE) logs -f debezium

logs-fluss:
	$(COMPOSE) logs -f debezium-fluss fluss-coordinator fluss-tablet fluss-tiering

verify: env
	$(COMPOSE) run --build --rm verify

verify-fluss: env
	DQ_ICEBERG_NAMESPACE=fluss DQ_CHAIN=fluss $(COMPOSE) run --build --rm verify

maintain: env
	$(COMPOSE) run --build --rm verify python maintenance.py

verify-unit: env
	$(COMPOSE) run --build --rm verify pytest -q tests/test_checks_unit.py

down:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down

clean:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down -v
