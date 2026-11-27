# Needs: pip install -r requirements-dev.txt; npm ci in dashboard. Backend tests need `docker compose --profile core up -d`
# (service-backed tests skip otherwise). Windows: make PY=.venv/Scripts/python
.RECIPEPREFIX = >
PY ?= python
.PHONY: test lint
test:
> $(PY) -m pytest -q
> cd dashboard && npm test
lint:
> $(PY) -m ruff check . --select E9,F63,F7,F82
