.PHONY: test lint format check-pins build check clean

SHELL := /usr/bin/env bash
SH_SCRIPTS := install.sh \
	src/runr/assets/prepare-host.sh \
	src/runr/permanent/assets/access.sh \
	src/runr/permanent/assets/bootstrap.sh \
	src/runr/permanent/assets/ci-control \
	src/runr/permanent/assets/update.sh \
	src/runr/permanent/assets/verify.sh

test:
	PYTHONPATH=src python3 -B -m unittest -v

check-pins:
	python3 -B scripts/sync-pins.py --check

sync-pins:
	python3 -B scripts/sync-pins.py --apply

lint:
	uvx ruff check .
	uvx ruff format --check .
	for f in $(SH_SCRIPTS) src/runr/permanent/assets/enable-images.sh src/runr/permanent/assets/prepare-images.sh; do bash -n "$$f"; done
	uvx --from shellcheck-py shellcheck -x -S warning $(SH_SCRIPTS)
	for f in src/runr/permanent/assets/general.yaml src/runr/permanent/assets/db.yaml src/runr/permanent/assets/browser.yaml; do docker compose -f "$$f" config -q; done

format:
	uvx ruff format .
	python3 -B scripts/sync-pins.py --apply

build:
	rm -rf dist
	uv build

check: check-pins lint test

clean:
	rm -rf dist build *.egg-info src/*.egg-info .ruff_cache
