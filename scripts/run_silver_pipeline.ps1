param([ValidateSet("incremental", "rebuild")][string]$HistoryMode = "incremental")
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\pipeline_utils.ps1"

$jobs = @(
    "src\bronze\ingest_snapshots_bronze.py",
    "src\bronze\audit_bronze_state.py",
    "src\silver\iceberg_smoke_check.py",
    "src\silver\build_listing_core_spark.py",
    "src\silver\build_listing_history.py",
    "src\silver\build_location.py",
    "src\silver\build_listing_feature.py",
    "src\silver\verify_silver.py"
)

Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $python = if (Test-Path .venv/Scripts/python.exe) { ".venv/Scripts/python.exe" } else { "python" }
    Invoke-Native { docker compose up -d minio minio-init iceberg-rest spark-master spark-worker } "Cannot start core Docker services"
    foreach ($job in $jobs) {
        if ($job -eq "src\bronze\ingest_snapshots_bronze.py") {
            Invoke-Native { & "$PSScriptRoot\run_spark.ps1" $job --skip-existing } "Bronze snapshot reuse failed"
        } elseif ($job -eq "src\silver\build_listing_history.py") {
            Invoke-Native { & "$PSScriptRoot\run_spark.ps1" $job --mode $HistoryMode } "History job failed"
        } else {
            Invoke-SparkJobs @($job) "Silver"
        }
    }
    Invoke-Native { & $python -m pytest -q } "Unit tests failed"
} finally {
    Pop-Location
}

Write-Host "`nSILVER PIPELINE PASS" -ForegroundColor Green
