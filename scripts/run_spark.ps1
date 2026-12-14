param(
    [Parameter(Mandatory=$true)]
    [string]$App,
    [Parameter(ValueFromRemainingArguments=$true)]
    [string[]]$AppArgs
)

$ErrorActionPreference = "Stop"
$trinoStates = @(docker ps -a --filter "name=^/tlcn_trino$" --format "{{.State}}")
if ($LASTEXITCODE -ne 0) { throw "Cannot check the catalog write window: Docker is unavailable" }
foreach ($state in $trinoStates) {
    if ($state.Trim() -notin @("created", "exited", "dead")) {
        throw "Trino is active: stop tlcn_trino before manual Spark jobs; restart query/dashboard after the pipeline finishes"
    }
}

$containerPath = "/opt/project/" + ($App -replace "\\", "/")

$previousPreference = $ErrorActionPreference
$ErrorActionPreference = "Continue"
# Steps of LOCAL_JOBS (src/orchestration/pipeline.py) need scikit-learn: they run in the Airflow image, not in Spark.
$localJobs = @("src/quality/bq4_reprice_model.py")
$relativeApp = $App -replace "\\", "/"
try {
    if ($relativeApp -in $localJobs) {
        $airflow = @(docker ps --filter "name=^/tlcn_airflow$" --format "{{.State}}")
        if ($airflow.Count -eq 0 -or $airflow[0].Trim() -ne "running") {
            throw "$relativeApp runs in tlcn_airflow: start it with 'docker compose --profile orchestration up -d --wait airflow'"
        }
        docker exec -e PYTHONPATH=/opt/project -w /opt/project tlcn_airflow `
            python -m src.orchestration.publication --local $relativeApp 2>&1 | ForEach-Object { "$_" }
    } else {
        docker exec -e PYTHONPATH=/opt/project tlcn_spark_master `
            python3 -m src.orchestration.publication $relativeApp @AppArgs 2>&1 | ForEach-Object { "$_" }
    }
    $jobExitCode = $LASTEXITCODE
} finally {
    $ErrorActionPreference = $previousPreference
}


exit $jobExitCode
