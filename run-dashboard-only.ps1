# WORLDINTEL dashboard WITHOUT Docker: direct-GDELT fallback mode.
# Use this for a quick demo if the full pipeline is not running.
# The dashboard labels itself "FALLBACK - DIRECT GDELT" in this mode.
# If PowerShell blocks this script, run once in the same window:
#   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".venv\Scripts\streamlit.exe")) {
    if (-not (Test-Path ".venv")) { python -m venv .venv }
    .\.venv\Scripts\python -m pip install -r requirements.txt
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Package install failed - see the error above. Check 'python --version' (need 3.11+), then delete the .venv folder and retry."
        exit 1
    }
}
$env:WORLDINTEL_FORCE_FALLBACK = "1"
Write-Host "Opening http://localhost:8501  (Ctrl+C to stop)"
.\.venv\Scripts\streamlit run app/dashboard.py
