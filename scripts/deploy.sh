#!/bin/bash
#
# Mini Data Platform - Deployment Script
# Automates the full deployment process
#

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Wait for a service to be healthy
wait_for_service() {
    local service=$1
    local url=$2
    local max_attempts=${3:-30}
    local attempt=1

    log_info "Waiting for $service to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if curl -sf "$url" > /dev/null 2>&1; then
            log_info "$service is ready!"
            return 0
        fi
        echo -n "."
        sleep 2
        attempt=$((attempt + 1))
    done
    
    log_error "$service failed to start after $max_attempts attempts"
    return 1
}

# Main deployment function
deploy() {
    cd "$PROJECT_DIR"
    
    echo "=============================================="
    echo "  Mini Data Platform - Deployment"
    echo "=============================================="
    echo ""

    # Step 1: Build images
    log_info "Step 1/6: Building Docker images..."
    docker compose build --quiet
    
    # Step 2: Start core infrastructure
    log_info "Step 2/6: Starting core infrastructure (Postgres, Zookeeper, Kafka)..."
    docker compose up -d postgres zookeeper
    sleep 5
    docker compose up -d kafka
    
    # Step 3: Wait for Kafka (using docker compose health check) and start dependent services
    log_info "Step 3/6: Waiting for Kafka to be healthy..."
    
    # Wait for Kafka container to be healthy (uses built-in healthcheck)
    local kafka_attempts=0
    local max_kafka_attempts=60
    while [ $kafka_attempts -lt $max_kafka_attempts ]; do
        kafka_status=$(docker inspect --format='{{.State.Health.Status}}' kafka 2>/dev/null || echo "not_found")
        if [ "$kafka_status" = "healthy" ]; then
            log_info "Kafka is healthy!"
            break
        fi
        echo -n "."
        sleep 2
        kafka_attempts=$((kafka_attempts + 1))
    done
    
    if [ "$kafka_status" != "healthy" ]; then
        log_warn "Kafka health status: $kafka_status - continuing anyway..."
    fi
    
    log_info "Starting Debezium, Schema Registry, and MinIO..."
    docker compose up -d schema-registry debezium minio
    sleep 5
    docker compose up -d minio-setup
    
    # Step 4: Initialize database
    log_info "Step 4/6: Initializing PostgreSQL database..."
    wait_for_service "Debezium" "http://localhost:8083" 60
    docker compose up init-db
    
    # Step 5: Register Debezium connector
    log_info "Step 5/6: Registering Debezium PostgreSQL connector..."
    sleep 5  # Give Debezium a moment to fully initialize
    
    # Check if connector already exists
    if curl -sf "http://localhost:8083/connectors/postgres-connector" > /dev/null 2>&1; then
        log_warn "Connector already exists, updating..."
        curl -sf -X PUT \
            -H "Content-Type: application/json" \
            --data @connectors/postgres-connector.json \
            "http://localhost:8083/connectors/postgres-connector/config"
    else
        curl -sf -X POST \
            -H "Content-Type: application/json" \
            --data @connectors/postgres-connector.json \
            "http://localhost:8083/connectors"
    fi
    
    log_info "Connector registered successfully!"
    
    # Step 6: Start Spark
    log_info "Step 6/6: Starting Spark cluster and streaming job..."
    docker compose up -d spark-master spark-worker
    wait_for_service "Spark Master" "http://localhost:8080" 30
    docker compose up -d spark-streaming
    
    echo ""
    echo "=============================================="
    echo "  Deployment Complete!"
    echo "=============================================="
    echo ""
    echo "Services running:"
    echo "  - PostgreSQL:      localhost:5432"
    echo "  - Kafka:           localhost:9092"
    echo "  - Schema Registry: http://localhost:8081"
    echo "  - Debezium:        http://localhost:8083"
    echo "  - Spark Master:    http://localhost:8080"
    echo "  - MinIO Console:   http://localhost:9001"
    echo "    (user: minioadmin, pass: minioadmin123)"
    echo ""
    echo "To view logs:"
    echo "  docker compose logs -f [service-name]"
    echo ""
    echo "To run the Kafka consumer for validation:"
    echo "  docker compose --profile validation up kafka-consumer"
    echo ""
}

# Cleanup function
cleanup() {
    cd "$PROJECT_DIR"
    log_info "Stopping all services..."
    docker compose down -v
    log_info "Cleanup complete!"
}

# Show usage
usage() {
    echo "Usage: $0 {deploy|cleanup|status}"
    echo ""
    echo "Commands:"
    echo "  deploy  - Deploy all services"
    echo "  cleanup - Stop all services and remove volumes"
    echo "  status  - Show status of all services"
}

# Show status
status() {
    cd "$PROJECT_DIR"
    echo "Service Status:"
    echo "==============="
    docker compose ps
}

# Main
case "${1:-deploy}" in
    deploy)
        deploy
        ;;
    cleanup)
        cleanup
        ;;
    status)
        status
        ;;
    *)
        usage
        exit 1
        ;;
esac
