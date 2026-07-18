#!/bin/bash
set -e

echo "========================================"
echo "  Football Data Pipeline - Setup"
echo "========================================"
echo ""

# Check Docker
if ! command -v docker &> /dev/null; then
    echo "[ERROR] Docker not found. Install it first."
    exit 1
fi
echo "[OK] Docker found"

# Copy .env if not exists
if [ ! -f ../.env ]; then
    cp ../.env.example ../.env
    echo "[OK] .env file created from .env.example"
else
    echo "[OK] .env already exists"
fi

echo ""
echo "Starting containers..."
cd ..

docker compose up -d --build

echo ""
echo "========================================"
echo "  Pipeline started successfully!"
echo "========================================"
echo ""
echo "  Dashboard: http://localhost:8501"
echo "  Airflow:   http://localhost:8080"
echo "  Kafka:     localhost:9092"
echo "  Postgres:  localhost:5432"
echo ""
echo "  Logs: docker compose logs -f producer consumer"
echo "  Stop:  docker compose down"
