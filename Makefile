.PHONY: setup up down test clean logs replay load

setup:
	@echo "Installing dependencies..."
	pip install -r requirements.txt

up:
	@echo "Starting infrastructure..."
	docker-compose -f docker/docker-compose.yml up -d

down:
	@echo "Stopping infrastructure..."
	docker-compose -f docker/docker-compose.yml down

logs:
	@docker-compose -f docker/docker-compose.yml logs -f

test:
	@echo "Running unit tests..."
	pytest tests/

load:
	@echo "Running load test..."
	python scripts/load_test_stream.py

replay:
	@echo "Replaying stream events..."
	python scripts/replay_stream_events.py

clean:
	@echo "Cleaning data directories..."
	rm -rf data/*