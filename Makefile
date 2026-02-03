.PHONY: help build test clean run-example run-standalone k8s-deploy k8s-logs k8s-clean health metrics

# Default target
help:
	@echo "Kafka Sidecar Kotlin Native TCP - Development Commands"
	@echo ""
	@echo "Prerequisites:"
	@echo "  - Kubernetes cluster with Kafka broker running"
	@echo "  - kubectl configured to access your cluster"
	@echo ""
	@echo "Building:"
	@echo "  make build              Build all modules"
	@echo "  make test               Run all tests"
	@echo "  make clean              Clean build artifacts"
	@echo ""
	@echo "Application Examples:"
	@echo "  make run-example        Run Spring Boot example (local)"
	@echo "  make run-standalone     Run Kotlin standalone example (local)"
	@echo ""
	@echo "Kubernetes:"
	@echo "  make k8s-deploy         Deploy sidecar to Kubernetes"
	@echo "  make k8s-logs           View Kubernetes logs"
	@echo "  make k8s-clean          Delete Kubernetes resources"
	@echo ""
	@echo "Monitoring (when port-forwarded):"
	@echo "  make health             Check sidecar health"
	@echo "  make metrics            View sidecar metrics"
	@echo ""

# Build targets
build:
	./gradlew build

test:
	./gradlew test

clean:
	./gradlew clean
	rm -rf build/

# Run examples (local development)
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

# Metrics and monitoring (requires port-forward to pod)
metrics:
	@echo "Fetching sidecar metrics..."
	@curl -s http://localhost:9090/actuator/prometheus | grep -E "kafka_producer|kafka_consumer|tcp_"

health:
	@echo "Sidecar health:"
	@curl -s http://localhost:9090/health | jq . || curl -s http://localhost:9090/health
	@echo ""
	@echo "Readiness:"
	@curl -s http://localhost:9090/ready | jq . || curl -s http://localhost:9090/ready
