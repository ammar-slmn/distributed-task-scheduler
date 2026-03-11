param(
    [string[]]$Services = @()
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ($Services.Length -gt 0) {
    docker compose logs -f @Services
} else {
    docker compose logs -f
}
