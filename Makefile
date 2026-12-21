PYTHON ?= python
API ?= http://localhost:8000

.PHONY: install up down logs test perf e2e lint demo

install:          ## install the service and the dev tools
	$(PYTHON) -m pip install -e ".[dev]"

up:               ## build and start the whole stack (Kafka, MongoDB, Redis, API, consumer)
	docker compose up -d --build --wait

down:             ## stop the stack and remove its data
	docker compose down -v

logs:             ## follow the API and consumer logs
	docker compose logs -f api consumer

test:             ## unit + integration tests (Docker needed), 100% branch coverage enforced
	$(PYTHON) -m pytest --cov

perf:             ## latency smoke test on a 10,000-deep chain (Docker needed)
	$(PYTHON) -m pytest -m perf -s

e2e:              ## acceptance tests against the running stack (run `make up` first)
	$(PYTHON) -m pytest -m e2e -v

lint:
	$(PYTHON) -m ruff check app scripts tests
	$(PYTHON) -m ruff format --check app scripts tests

demo:             ## out-of-order arrival, then a replay, against the running stack
	$(PYTHON) -m scripts.produce_events out-of-order --depth 4 --prefix demo
	sleep 2
	curl -s $(API)/tasks/demo-3/dependencies; echo
	$(PYTHON) -m scripts.produce_events replay --depth 4 --prefix demo
	sleep 2
	curl -s $(API)/tasks/demo-3/dependencies; echo
	docker compose logs consumer --tail 4
