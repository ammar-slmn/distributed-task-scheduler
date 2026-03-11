param(
    [int]$Count = 2
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

docker compose up -d --scale worker=$Count worker
