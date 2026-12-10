PYTHON ?= $(shell if [ -x .venv/bin/python ]; then echo .venv/bin/python; else echo python3; fi)

# Spark 4 suporta Java 17/21; em macOS força o 17 quando existir (Java 25 falha).
JAVA17 := $(shell /usr/libexec/java_home -v 17 2>/dev/null)
ifneq ($(JAVA17),)
export JAVA_HOME := $(JAVA17)
endif

.PHONY: help install generate silver gold sql load verify-load export-pbi test test-sql clean up down

help:
	@echo "Alvos disponíveis:"
	@echo "  make install     -> instala dependências Python"
	@echo "  make generate    -> gera a camada Bronze (dados sintéticos)"
	@echo "  make silver      -> corre o pipeline Bronze -> Silver"
	@echo "  make gold        -> corre a camada Gold (SLA, episódios, penalidades)"
	@echo "  make sql         -> cria base, schemas, DDL e views no SQL Server"
	@echo "  make load        -> carrega Gold -> staging e promove (transacional)"
	@echo "  make verify-load -> compara contagens e somas Delta/SQL Server"
	@echo "  make export-pbi  -> datasets CSV para o Power BI Web (dashboard/powerbi)"
	@echo "  make test        -> corre os testes com pytest"
	@echo "  make test-sql    -> testes de integração com SQL Server"
	@echo "  make up          -> sobe o SQL Server local (docker compose)"
	@echo "  make down        -> para o SQL Server local"
	@echo "  make clean       -> remove artefactos Python e dados gerados"

install:
	$(PYTHON) -m pip install -r requirements.txt

generate:
	$(PYTHON) src/generator/generate_data.py

silver:
	PYTHONPATH=src $(PYTHON) -m transform.silver_job

gold:
	PYTHONPATH=src $(PYTHON) -m gold.gold_job

sql:
	PYTHONPATH=src $(PYTHON) -m load.sqlserver_load --ddl-only

load:
	PYTHONPATH=src $(PYTHON) -m load.sqlserver_load --skip-ddl --verify

verify-load:
	PYTHONPATH=src $(PYTHON) -m load.sqlserver_load --verify-only

export-pbi:
	PYTHONPATH=src $(PYTHON) -m export.powerbi_export

test:
	$(PYTHON) -m pytest tests -v

test-sql:
	MSSQL_TEST=1 $(PYTHON) -m pytest tests/test_sqlserver_integration.py -v

up:
	docker compose up -d

down:
	docker compose down

clean:
	rm -rf data/bronze/* data/silver/* data/gold/*
	find . -type d -name "__pycache__" -prune -exec rm -rf {} +
	rm -rf .pytest_cache
