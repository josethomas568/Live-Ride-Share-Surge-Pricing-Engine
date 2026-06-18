.PHONY: up down topics logs generate ps clean install console stream stream-redis surge-peek kill-worker dashboards

# Bring up the full local stack (Redpanda, console, Spark, Redis).
up:
	docker compose up -d --build
	@echo "Redpanda console -> http://localhost:8080"
	@echo "Spark master UI  -> http://localhost:8081"

down:
	docker compose down

# Wipe volumes too (fresh broker + redis state).
clean:
	docker compose down -v

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

# Topics are auto-created by the topic-init service, but this re-runs it.
topics:
	docker compose run --rm topic-init

console:
	@echo "http://localhost:8080"

# Local python deps for running the generator from the host.
install:
	pip install -r requirements.txt

# Start the data firehose against the host-advertised listener.
generate:
	REDPANDA_BROKERS=localhost:19092 python -m ingestion.generator

# Sprint 2: submit the PySpark streaming job to the cluster (console sink).
stream:
	chmod +x stream_processing/submit_surge_job.sh
	./stream_processing/submit_surge_job.sh

# Sprint 3: same job, writing live surge multipliers into Redis + console.
stream-redis:
	chmod +x stream_processing/submit_surge_job.sh
	SINK=both ./stream_processing/submit_surge_job.sh

# Peek at the live surge state in Redis.
surge-peek:
	docker compose exec redis redis-cli ZREVRANGE surge:ranking 0 -1 WITHSCORES
	@echo "---"
	docker compose exec redis redis-cli HGETALL surge:zone:Z04

# Kill a Spark worker mid-stream to test checkpoint recovery (Sprint 3).
kill-worker:
	docker compose kill spark-worker
	@echo "worker killed — bring it back with: docker compose up -d spark-worker"

dashboards:
	@echo "Grafana    -> http://localhost:3000  (admin/admin)"
	@echo "Prometheus -> http://localhost:9090"
