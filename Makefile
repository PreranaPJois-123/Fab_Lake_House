.PHONY: install data run test lint chart clean

install:
	pip install -e ".[dev]"

data:
	python -m fablake.generate --out data/landing

run:
	python -m fablake.pipeline --conf conf/local.yml

test:
	pytest

lint:
	ruff check src tests scripts

chart:
	python scripts/plot_drift.py

clean:
	rm -rf data spark-warehouse metastore_db derby.log
