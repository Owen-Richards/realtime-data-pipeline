.PHONY: help install dev-install lint format test test-unit test-integration coverage clean docker-up docker-down docker-logs producer api

PYTHON := python
PIP := pip
PYTEST := pytest
DOCKER_COMPOSE := docker-compose -f infrastructure/docker/docker-compose.yml

help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install production dependencies
	$(PIP) install -r requirements.txt

dev-install: install ## Install development dependencies
	$(PIP) install -r requirements-dev.txt

lint: ## Run linting
	ruff check src/ tests/
	mypy src/ --ignore-missing-imports

format: ## Format code
	black src/ tests/
	isort src/ tests/
	ruff check --fix src/ tests/

test: test-unit ## Run all tests

test-unit: ## Run unit tests
	$(PYTEST) tests/unit/ -v

test-integration: ## Run integration tests (requires running services)
	$(PYTEST) tests/integration/ -v -m integration

coverage: ## Run tests with coverage
	$(PYTEST) --cov=src --cov-report=html --cov-report=term-missing
	@echo "Coverage report: htmlcov/index.html"

clean: ## Clean build artifacts
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info
	rm -rf .pytest_cache/
	rm -rf .coverage
	rm -rf htmlcov/
	rm -rf .mypy_cache/
	rm -rf .ruff_cache/
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete

docker-up: ## Start all Docker services
	$(DOCKER_COMPOSE) up -d
	@echo "Waiting for services to be healthy..."
	@sleep 30
	$(DOCKER_COMPOSE) ps

docker-down: ## Stop all Docker services
	$(DOCKER_COMPOSE) down

docker-logs: ## View Docker logs
	$(DOCKER_COMPOSE) logs -f

docker-clean: docker-down ## Remove all Docker resources
	$(DOCKER_COMPOSE) down -v --remove-orphans
	docker system prune -f

producer: ## Run the order producer locally
	$(PYTHON) -m src.producers.order_producer \
		--bootstrap-servers localhost:9092 \
		--topic orders \
		--rate 100

api: ## Run the API locally
	uvicorn src.api.main:app --host 0.0.0.0 --port 8080 --reload

terraform-init: ## Initialize Terraform
	cd infrastructure/terraform && terraform init

terraform-plan: ## Plan Terraform changes
	cd infrastructure/terraform && terraform plan -out=tfplan

terraform-apply: ## Apply Terraform changes
	cd infrastructure/terraform && terraform apply tfplan

build-images: ## Build all Docker images
	docker build -t pipeline/api:latest -f infrastructure/docker/Dockerfile.api .
	docker build -t pipeline/producer:latest -f infrastructure/docker/Dockerfile.producer .
	docker build -t pipeline/consumer:latest -f infrastructure/docker/Dockerfile.consumer .
