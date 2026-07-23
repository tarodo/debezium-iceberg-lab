COMPOSE = docker compose
PROFILES_ALL = --profile core --profile analysis --profile observability --profile scd

.PHONY: env up-core up-analysis up-obs up-scd up-all ps logs-debezium verify verify-unit scd-run down clean

env:
	@test -f .env || cp .env.example .env

up-core: env
	$(COMPOSE) --profile core up -d --build

up-analysis: env
	$(COMPOSE) --profile core --profile analysis up -d --build

up-obs: env
	$(COMPOSE) --profile core --profile observability up -d --build

up-scd: env
	$(COMPOSE) --profile core --profile scd up -d --build

up-all: env
	$(COMPOSE) $(PROFILES_ALL) up -d --build

ps:
	$(COMPOSE) $(PROFILES_ALL) ps

logs-debezium:
	$(COMPOSE) logs -f debezium

verify: env
	$(COMPOSE) run --build --rm verify

maintain: env
	$(COMPOSE) run --build --rm verify python maintenance.py

verify-unit: env
	$(COMPOSE) run --build --rm verify pytest -q tests/test_checks_unit.py

scd-run: env
	$(COMPOSE) --profile core --profile scd run --build --rm scd-runner python scd_runner.py --once

down:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down

clean:
	$(COMPOSE) $(PROFILES_ALL) --profile verify down -v
