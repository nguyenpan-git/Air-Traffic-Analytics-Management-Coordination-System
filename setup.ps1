# First run on a new machine. Needs only Docker Desktop. Safe to run again.
#   .\setup.ps1 live      create .env, build, load airports, start the radar
#   .\setup.ps1 history   build, load 3 months of BTS flights through Airflow, build gold and Superset
param([ValidateSet('live', 'history')][string]$Part = 'live')
Set-Location $PSScriptRoot

function Assert-Ok($what) { if ($LASTEXITCODE) { Write-Host "FAILED: $what" -ForegroundColor Red; exit 1 } }
function Wait-Until($what, $minutes, [scriptblock]$test) {
    Write-Host "Waiting for $what (up to $minutes minutes)..."
    $deadline = (Get-Date).AddMinutes($minutes)
    while (-not (& $test)) {
        if ((Get-Date) -gt $deadline) { Write-Host "FAILED: no $what after $minutes minutes" -ForegroundColor Red; exit 1 }
        Start-Sleep -Seconds 5
    }
}

docker info --format 'Docker {{.ServerVersion}}'
Assert-Ok 'Docker is not running. Start Docker Desktop first'

if (-not (Test-Path .env)) {
    $random = [Security.Cryptography.RandomNumberGenerator]::Create()
    $text = [regex]::Replace([IO.File]::ReadAllText("$PSScriptRoot/.env.example"), '(?<==)change-me[\w-]*', {
        $bytes = New-Object byte[] 16; $random.GetBytes($bytes); [BitConverter]::ToString($bytes).Replace('-', '').ToLower() })
    [IO.File]::WriteAllText("$PSScriptRoot/.env", $text)
    Write-Host 'Created .env with random passwords.'
}

if ($Part -eq 'live') {
    docker compose build spark-stream producer
    Assert-Ok 'image build'
    docker compose --profile core up -d
    Assert-Ok 'core services'
    docker compose --profile core up -d --wait iceberg-rest postgres kafka1 kafka2 kafka3
    Assert-Ok 'core services are not healthy'
    docker compose run --rm spark /app/lakehouse/batch.py reference
    Assert-Ok 'loading airports, runways and airlines'
    & "$PSScriptRoot/demo.ps1" live
    Assert-Ok 'streaming services'
    Wait-Until 'aircraft on the radar' 5 {
        [int](docker compose exec -T postgres psql -U atc -d ops -tAc "SELECT count(*) FROM serving.aircraft_latest WHERE source <> 'synthetic' AND event_ts > now() - interval '2 minutes'") -gt 0
    }
    Write-Host 'Radar: http://localhost:8501' -ForegroundColor Green
} else {
    docker compose build airflow superset
    Assert-Ok 'image build'
    & "$PSScriptRoot/demo.ps1" history
    Assert-Ok 'history services'
    Wait-Until 'Airflow' 5 { docker compose exec -T airflow airflow dags details ingest_bts 2>$null | Out-Null; $LASTEXITCODE -eq 0 }
    foreach ($dag in 'ingest_bts', 'build_gold', 'lake_maintenance') { docker compose exec -T airflow airflow dags unpause $dag }
    docker compose exec -T airflow airflow backfill create --dag-id ingest_bts --from-date 2026-07-01 --to-date 2026-09-01
    Assert-Ok 'starting the backfill'
    Wait-Until '3 months of flights in gold, progress at http://localhost:8080' 40 {
        "$(docker compose exec -T trino trino --execute 'SELECT count(DISTINCT month(flight_date)) FROM lake.gold.fact_historical_flights' 2>$null)" -match '3'
    }
    docker compose exec -T superset /app/.venv/bin/python /app/bootstrap.py
    Assert-Ok 'Superset dashboard'
    Write-Host 'Superset: http://localhost:8088/superset/dashboard/otp/ (user admin, password in .env)' -ForegroundColor Green
}
exit 0
