.PHONY: install minio-up minio-down sample bronze silver gold verify pipeline

PYTHON := .venv/bin/python
PIP := .venv/bin/pip

install:
	$(PIP) install -r requirements.txt

minio-up:
	docker compose up -d

minio-down:
	docker compose down

sample:
	$(PYTHON) data/sample/create_sample_retail_data.py

bronze:
	$(PYTHON) spark/jobs/bronze_ingest.py

silver:
	$(PYTHON) spark/jobs/silver_transform.py

gold:
	$(PYTHON) spark/jobs/gold_aggregate.py

verify:
	$(PYTHON) spark/jobs/verify_gold_outputs.py

pipeline: sample bronze silver gold verify
