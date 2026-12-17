CONFIG ?= baseline
CONCURRENCY ?= 4
export CONFIG
PYTHON ?= python
DC = docker compose
EXEC = $(DC) exec -T agent python -m
.PHONY: env up health seed test eval load down clean release-check switch rebuild-memory dev check-docker
check-docker:
	$(PYTHON) tools/check_docker.py
env:
	$(PYTHON) tools/env.py
up: env
	$(DC) --profile gpu up -d --build --wait
switch: env
	$(DC) up -d --no-deps --force-recreate --wait agent
health:
	$(DC) --profile gpu ps
	$(EXEC) nimbus.ops health
seed:
	$(EXEC) nimbus.ops seed
rebuild-memory:
	$(EXEC) nimbus.ops rebuild
test: env
	$(DC) --profile checks run --build --rm --no-deps test
release-check: test
	$(DC) --profile checks run --rm --no-deps test python tools/validate_data.py
eval:
	$(EXEC) nimbus.evaluate eval --variant $(CONFIG)
dev:
	$(EXEC) nimbus.evaluate dev --variant $(CONFIG)
load:
	$(EXEC) nimbus.evaluate load --variant $(CONFIG) --level $(CONCURRENCY)
down:
	$(DC) --profile gpu down
clean:
	$(DC) --profile gpu down -v
