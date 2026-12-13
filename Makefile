.PHONY: setup mock run rag reset clean help batch test

PYTHON = $(shell [ -f "venv/bin/python" ] && echo "venv/bin/python" || which python3 || echo "python3")

help:
	@echo "Available commands:"
	@echo "  make setup   - Install dependencies and start Docker PostgreSQL"
	@echo "  make mock    - Start the Progress OpenEdge mock server"
	@echo "  make run     - Launch the Master Orchestrator Pipeline (Interactive)"
	@echo "  make batch   - Run the Master Orchestrator in Headless Batch Mode"
	@echo "  make test    - Run Automated Verification & Regression Suite"
	@echo "  make rag     - Launch the Agentic RAG Knowledge Layer"
	@echo "  make reset   - Reset environment (clear DuckDB & PostgreSQL schemas)"
	@echo "  make clean   - Stop Docker containers and clean local state"

setup:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements.txt
	docker-compose up -d --no-recreate postgres_db

mock:
	$(PYTHON) src/mock_openedge_server.py

run:
	$(PYTHON) -u src/pipeline.py

batch:
	$(PYTHON) -u src/pipeline.py --batch

test:
	$(PYTHON) -m unittest discover -s tests -p "test_*.py" -v

rag:
	$(PYTHON) src/agent_rag.py

reset:
	$(PYTHON) src/reset.py

clean:
	docker-compose down -v
	rm -f data_engine.duckdb pipeline_execution.log