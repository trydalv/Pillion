.PHONY: help build test clean docker-build sidecar-up sidecar-down sidecar-logs run-example run-standalone

# Default target
help:
	@echo "Kafka Sidecar Kotlin Native TCP - Development Commands"
	@echo ""
	@echo "Prerequisites:"
	@echo "  - You must have a Kafka broker already running"
	@echo "  - Set KAFKA_BOOTSTRAP_SERVERS in .env file"
	@echo ""
	@echo "Sidecar Operations:"
	@echo "  make sidecar-up         Start sidecar (connects to your Kafka broker)"
	@echo "  make sidecar-down       Stop sidecar"
	@echo "  make sidecar-logs       View sidecar logs"
	@echo "  make sidecar-restart    Restart sidecar"
	@echo "  make sidecar-clean      Stop and remove sidecar container"
	@echo "  make docker-build       Build Docker image for sidecar"
	@echo ""
	@echo "Application Examples:"
	@echo "  make run-example        Run Spring Boot example"
	@echo "  make run-standalone     Run Kotlin standalone example"
	@echo ""
	@echo "Building:"
	@echo "  make build              Build all modules"
	@echo "  make test               Run all tests"
	@echo "  make clean              Clean build artifacts"
	@echo ""
	@echo "Monitoring:"
	@echo "  make health             Check sidecar health"
	@echo "  make metrics            View sidecar metrics"
	@echo ""
	@echo "Kubernetes:"
	@echo "  make k8s-deploy         Deploy to Kubernetes"
	@echo "  make k8s-logs           View Kubernetes logs"
	@echo "  make k8s-clean          Delete Kubernetes resources"
	@echo ""

# Build targets
build:
	./gradlew build

test:
	./gradlew test

clean:
	./gradlew clean
	rm -rf build/

# Sidecar targets
docker-build:
	docker-compose build kafka-sidecar

sidecar-up:
	@echo "Starting Kafka Sidecar..."
	@echo ""
	@echo "Prerequisites:"
	@echo "  1. Kafka broker must be running"
	@echo "  2. Set KAFKA_BOOTSTRAP_SERVERS in .env file"
	@echo ""
	docker-compose up -d
	@sleep 3
	@docker-compose ps
	@echo ""
	@echo "Sidecar started!"
	@echo ""
	@echo "Sidecar TCP:     localhost:7000"
	@echo "Sidecar metrics: http://localhost:9090"
	@echo ""
	@echo "Next: Run 'make run-example' to start the Spring Boot example"

sidecar-down:
	docker-compose down

sidecar-clean:
	docker-compose down -v
	@echo "Sidecar container stopped and removed"

sidecar-logs:
	docker-compose logs -f kafka-sidecar

sidecar-restart:
	docker-compose restart kafka-sidecar
	@echo "Sidecar restarted. Checking health..."
	@sleep 2
	@curl -s http://localhost:9090/health | jq . || echo "Health check failed"

# Legacy aliases (for backward compatibility)
docker-up: sidecar-up
docker-down: sidecar-down
docker-logs: sidecar-logs
docker-clean: sidecar-clean

# Run examples
run-example:
	@echo "Starting Spring Boot example..."
	@echo "App will be available at http://localhost:8080"
	@echo ""
	./gradlew :examples:spring-boot-example:bootRun

run-standalone:
	./gradlew :examples:kotlin-standalone:run

# Kubernetes targets
k8s-deploy:
	./scripts/deploy-sidecar.sh

k8s-logs:
	kubectl logs -f -l app=kafka-sidecar -n confluent-operator

k8s-clean:
	kubectl delete -f deployment/kubernetes/base/ -n confluent-operator

# Quickstart target
quickstart: sidecar-up
	@echo ""
	@echo "Sidecar started!"
	@echo ""
	@echo "Sidecar endpoints:"
	@echo "  - TCP:     localhost:7000"
	@echo "  - Metrics: http://localhost:9090"
	@echo ""
	@echo "Next steps:"
	@echo "  1. Ensure your Kafka broker is running"
	@echo "  2. Verify sidecar can connect: make health"
	@echo "  3. Run example app: make run-example"
	@echo "  4. Send test message via example app"
	@echo ""
	@echo "See docs/QUICKSTART.md for full tutorial"

# Development convenience targets
dev: sidecar-up run-example

# Metrics and monitoring
metrics:
	@echo "Fetching sidecar metrics..."
	@curl -s http://localhost:9090/actuator/prometheus | grep -E "kafka_producer|kafka_consumer|tcp_"

health:
	@echo "Sidecar health:"
	@curl -s http://localhost:9090/health | jq . || curl -s http://localhost:9090/health
	@echo ""
	@echo "Readiness:"
	@curl -s http://localhost:9090/ready | jq . || curl -s http://localhost:9090/ready
