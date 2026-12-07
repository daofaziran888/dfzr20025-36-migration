.PHONY: setup install run test migrate-status migrate migrate-reconcile migrate-verify rollback
setup install:
	python3 backend/install_dependencies.py
run:
	cd backend && .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000
test:
	cd backend && .venv/bin/python -m unittest discover -s tests
migrate-status:
	cd backend && .venv/bin/python -m app.queue_migration status
migrate:
	cd backend && .venv/bin/python -m app.queue_migration migrate
migrate-reconcile:
	cd backend && .venv/bin/python -m app.queue_migration reconcile
migrate-verify:
	cd backend && .venv/bin/python -m app.queue_migration verify
rollback:
	cd backend && .venv/bin/python -m app.queue_migration rollback
