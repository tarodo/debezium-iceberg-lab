COMPOSE = docker compose
PROFILES_ALL = --profile core --profile ingestr --profile analysis --profile observability

.PHONY: env up-core up-analysis up-obs up-all up-ingestr logs-ingestr \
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

# ---- ingestr lab ----
up-ingestr: env
	$(COMPOSE) --profile ingestr up -d --build

logs-ingestr:
	$(COMPOSE) logs -f ingestr-runner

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
