param([switch]$Build,[switch]$Demo,[switch]$Graphes)
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Échec docker : $args" }
}
Invoke-Docker info --format '{{.ServerVersion}}'
if ($Build) { Invoke-Docker compose build }
Invoke-Docker compose up -d
Invoke-Docker compose ps
if ($Demo) {
    Invoke-Docker compose exec -T jupyter python -u scripts/demo.py
} elseif ($Graphes) {
    Invoke-Docker compose exec -T jupyter python -u scripts/graphs.py
    Invoke-Docker compose exec -T jupyter bash scripts/graphx.sh
}
