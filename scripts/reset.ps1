Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not (Test-Path ".env")) {
    throw ".env is missing. Copy .env.example to .env and adjust values before running this script."
}

docker compose down -v --remove-orphans
docker compose up --build -d
