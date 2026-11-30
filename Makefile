.PHONY: check lint typecheck test test-int fmt net eval up down-dry stream-up init-stack dataset train vms-eval frontend api

COMPOSE = docker compose -f infrastructure/docker-compose.yml

check: lint typecheck test

lint:
	uv run ruff check .
	uv run ruff format --check .

typecheck:
	uv run mypy

test:
	uv run pytest

test-int:
	uv run pytest tests/integration -m integration

fmt:
	uv run ruff format .
	uv run ruff check --fix .

net:
	uv run smartflow net build --network grid3x3

eval:
	uv run smartflow eval --scenario rush_hour --controllers fixed,webster,actuated,maxpressure --seeds 1-5 --jobs 4

# --- Phase 3: prediction + VMS (ADR-009)
dataset:
	uv run smartflow eval --scenario normal --controllers fixed,webster,actuated,maxpressure --seeds 1-5 --jobs 4
	uv run smartflow eval --scenario rush_hour --controllers fixed,webster,actuated,maxpressure --seeds 1-5 --jobs 4
	uv run smartflow eval --scenario incident --controllers fixed,webster,actuated,maxpressure --seeds 1-5 --jobs 4
	uv run smartflow dataset build   # --runs mặc định 'data/runs/*'

train:
	uv run smartflow train --target queue_total --horizon 300

vms-eval:
	uv run smartflow eval --scenario vms_test --controllers maxpressure --vms-p 0,0.2,0.4,0.6 --seeds 1-5 --jobs 4

# --- Phase 2: hạ tầng (SPEC §11.3)
up:
	$(COMPOSE) --profile core up -d --wait

# Chỉ in những gì sẽ bị xóa (container + volume); chạy thật cần gõ tay `docker compose ... down -v`.
down-dry:
	$(COMPOSE) --profile core --profile stream --dry-run down -v

# Job Flink được submit tự động cho mỗi lần publish (ADR-008), không có target submit riêng.
stream-up:
	$(COMPOSE) --profile stream up -d --build

init-stack: up
	uv run smartflow kafka create-topics
	uv run smartflow db migrate

# --- Phase 4: API + dashboard (ADR-010)
frontend:
	cd frontend && npm ci && npm run build

api:
	uv run smartflow api --port 8000
