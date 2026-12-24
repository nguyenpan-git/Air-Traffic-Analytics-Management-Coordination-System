# Runs one half of the demo at a time so it fits in RAM. Data is kept when switching.
#   .\demo.ps1 live      radar, CDC and alerts (Kafka, Debezium, Spark, Streamlit)
#   .\demo.ps1 history   Airflow, Trino, Superset, Streamlit
#   .\demo.ps1 stop
param([Parameter(Mandatory)][ValidateSet('live', 'history', 'stop')][string]$Part)
Set-Location $PSScriptRoot
$shared = 'postgres', 'seaweedfs', 'iceberg-rest', 'dashboard'
$live = 'kafka1', 'kafka2', 'kafka3', 'kafka-init', 'connect', 'connect-init', 'producer', 'spark-stream'
$history = 'trino', 'airflow', 'superset'
switch ($Part) {
    'live'    { docker compose --profile '*' stop $history; docker compose --profile '*' up -d --no-build ($shared + $live) }
    'history' { docker compose --profile '*' stop $live; docker compose --profile '*' up -d --no-build ($shared + $history) }
    'stop'    { docker compose --profile '*' stop }
}
exit $LASTEXITCODE
