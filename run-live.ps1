# WORLDINTEL live module: GDELT -> Kafka -> Spark Streaming -> MongoDB -> dashboard.
# Needs Docker Desktop running (give it ~6 GB RAM). First load takes a few
# minutes while the producer backfills 26 h of events.
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

docker compose up -d --build producer stream dashboard
Write-Host ""
Write-Host "Dashboard:  http://localhost:8501"
Write-Host "Logs:       docker compose logs -f producer stream"
Write-Host "Stop:       docker compose stop producer stream dashboard"
