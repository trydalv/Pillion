.PHONY: help build test docker-build docker-load k8s-deploy k8s-delete clean

help:
	@echo "Kafka Sidecar Kotlin Native TCP - Development Commands"
	@echo ""
	@echo "Building:"
	@echo "  make build              - Build all modules"
	@echo "  make test               - Run all tests"
	@echo "  make docker-build       - Build Docker image"
	@echo "  make docker-load        - Load image into Kubernetes"
	@echo ""
	@echo "Kubernetes:"
	@echo "  make k8s-deploy         - Deploy sidecar to Kubernetes"
	@echo "  make k8s-delete         - Delete sidecar from Kubernetes"
	@echo "  make k8s-logs           - View sidecar logs"
	@echo ""
	@echo "Examples:"
	@echo "  make run-standalone     - Run Kotlin standalone example"
	@echo "  make run-spring-boot    - Run Kotlin Spring Boot example"
	@echo ""
	@echo "Development:"
	@echo "  make clean              - Clean build artifacts"

# Build commands
build:
	./gradlew build

test:
	./gradlew test

docker-build:
	docker build -t kafka-sidecar-kotlin-native-tcp:latest .

docker-load: docker-build
	docker save kafka-sidecar-kotlin-native-tcp:latest | nerdctl -n k8s.io load

# Kubernetes commands
k8s-deploy:
	kubectl apply -f kafka-sidecar-server/deployments/configmap.yaml
	kubectl apply -f kafka-sidecar-server/deployments/deployment-sidecar.yaml
	kubectl apply -f kafka-sidecar-server/deployments/service.yaml

k8s-delete:
	kubectl delete -f kafka-sidecar-server/deployments/deployment-sidecar.yaml || true
	kubectl delete -f kafka-sidecar-server/deployments/service.yaml || true
	kubectl delete -f kafka-sidecar-server/deployments/configmap.yaml || true

k8s-logs:
	kubectl logs -l app=kafka-sidecar-native-tcp -f --tail=100

# Example commands
run-standalone:
	./gradlew :examples:kotlin-standalone:run

run-spring-boot:
	./gradlew :examples:kotlin-spring-boot:bootRun

# Clean
clean:
	./gradlew clean
	rm -rf */build
	rm -rf */*/build
