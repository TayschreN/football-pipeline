Write-Host "========================================" -ForegroundColor Green
Write-Host "  Football Data Pipeline - Setup" -ForegroundColor Green
Write-Host "========================================" -ForegroundColor Green
Write-Host ""

# Check Docker
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    Write-Host "[ERROR] Docker nao encontrado. Instale Docker Desktop:" -ForegroundColor Red
    Write-Host "        https://www.docker.com/products/docker-desktop/" -ForegroundColor Red
    exit 1
}

Write-Host "[OK] Docker encontrado" -ForegroundColor Green

# Check Docker Compose
if (-not (docker compose version 2>$null)) {
    Write-Host "[ERROR] Docker Compose nao encontrado" -ForegroundColor Red
    exit 1
}

Write-Host "[OK] Docker Compose encontrado" -ForegroundColor Green

# Copy .env if not exists
if (-not (Test-Path "..\.env")) {
    Copy-Item "..\.env.example" "..\.env"
    Write-Host "[OK] Arquivo .env criado a partir de .env.example" -ForegroundColor Green
} else {
    Write-Host "[OK] Arquivo .env ja existe" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Iniciando containers..." -ForegroundColor Cyan

Set-Location ..
docker compose up -d --build

if ($?) {
    Write-Host ""
    Write-Host "========================================" -ForegroundColor Green
    Write-Host "  Pipeline iniciado com sucesso!" -ForegroundColor Green
    Write-Host "========================================" -ForegroundColor Green
    Write-Host ""
    Write-Host "  Dashboard: http://localhost:8501" -ForegroundColor Cyan
    Write-Host "  Airflow:   http://localhost:8080" -ForegroundColor Cyan
    Write-Host "  Kafka:     localhost:9092" -ForegroundColor Cyan
    Write-Host "  Postgres:  localhost:5432" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "  Para ver logs:" -ForegroundColor Yellow
    Write-Host "    docker compose logs -f producer consumer" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "  Para parar:" -ForegroundColor Yellow
    Write-Host "    docker compose down" -ForegroundColor Yellow
} else {
    Write-Host "[ERROR] Falha ao iniciar containers" -ForegroundColor Red
}
