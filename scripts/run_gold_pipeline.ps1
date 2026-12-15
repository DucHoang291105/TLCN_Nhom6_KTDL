$ErrorActionPreference = "Stop"
. "$PSScriptRoot\pipeline_utils.ps1"

$jobs = @(
    "src\gold\build_dimensions.py",
    "src\gold\build_fact_listing.py",
    "src\gold\build_price_benchmark.py",
    "src\gold\build_price_model.py",
    "src\gold\build_budget_tradeoff.py",
    "src\gold\build_area_substitution.py",
    "src\gold\build_commute_choice.py",
    "src\gold\build_data_quality.py",
    "src\gold\build_repricing.py",
    "src\gold\build_market_overview.py",
    "src\gold\build_listing_lifecycle.py",
    "src\gold\build_bq_evidence.py",
    "src\gold\build_land_price_ref.py",
    "src\gold\build_listing_check.py",
    "src\gold\build_reprice_snapshot.py",
    "src\quality\bq4_reprice_model.py",
    "src\gold\build_reprice_score.py",
    "src\gold\verify_gold.py"
)

Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $python = if (Test-Path .venv/Scripts/python.exe) { ".venv/Scripts/python.exe" } else { "python" }
    Invoke-Native { docker compose up -d minio minio-init iceberg-rest spark-master spark-worker } "Cannot start core Docker services"
    Invoke-SparkJobs $jobs "Gold"
    Invoke-Native { & $python -m pytest -q } "Unit tests failed"
} finally {
    Pop-Location
}

Write-Host "`nGOLD PIPELINE PASS" -ForegroundColor Green
