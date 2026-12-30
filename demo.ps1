# Runs one half of the demo at a time so it fits in RAM. Data is kept when switching.
#   .\demo.ps1 live      radar, CDC and alerts (Kafka, Debezium, Spark, Streamlit)
#   .\demo.ps1 history   Airflow, Trino, Superset, Streamlit
#   .\demo.ps1 stop
param([Parameter(Mandatory)][ValidateSet('live', 'history', 'stop')][string]$Part)
Set-Location $PSScriptRoot
$shared = 'postgres', 'seaweedfs', 'iceberg-rest', 'dashboard'
$live = 'kafka1', 'kafka2', 'kafka3', 'kafka-init', 'connect', 'connect-init', 'producer', 'spark-stream'
$history = 'trino', 'airflow', 'superset'

# Kafka keeps ADS-B for 2 days only. Records left unread at shutdown expire, and the stream then refuses to start.
function Stop-Live {
    if (-not (docker compose --profile '*' ps -q --status running spark-stream)) { return }
    docker compose --profile '*' stop producer connect
    Write-Host 'Waiting for Spark to read the remaining Kafka records...'
    $lastCommits = 'cd /checkpoints; for q in bronze ops density holding; do tail -n 1 $q/offsets/$(ls $q/commits | grep -v tmp | sort -n | tail -n 1); echo; done'
    $deadline = (Get-Date).AddSeconds(120)
    do {
        Start-Sleep -Seconds 3
        $end = @{}
        docker compose --profile '*' exec -T kafka1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka1:19092 |
            ForEach-Object { $topic, $partition, $offset = $_ -split ':'; $end["$topic/$partition"] = $offset }
        $queries = @(docker compose --profile '*' exec -T spark-stream sh -c $lastCommits | Where-Object { $_ -like '{*' })
        $behind = @(foreach ($query in $queries) {
            foreach ($topic in ($query | ConvertFrom-Json).PSObject.Properties) {
                foreach ($p in $topic.Value.PSObject.Properties) { if ("$($p.Value)" -ne $end["$($topic.Name)/$($p.Name)"]) { "$($topic.Name)/$($p.Name)" } }
            }
        })
        if ($queries.Count -eq 4 -and $behind.Count -eq 0) { Write-Host 'Everything was read.'; return }
    } while ((Get-Date) -lt $deadline)
    Write-Warning 'Spark did not catch up. Run "demo.ps1 live" again within 2 days, or see FAIL_ON_DATA_LOSS in README.md.'
}

switch ($Part) {
    'live'    { docker compose --profile '*' stop $history; docker compose --profile '*' up -d --no-build ($shared + $live) }
    'history' { Stop-Live; docker compose --profile '*' stop $live; docker compose --profile '*' up -d --no-build ($shared + $history) }
    'stop'    { Stop-Live; docker compose --profile '*' stop }
}
exit $LASTEXITCODE
