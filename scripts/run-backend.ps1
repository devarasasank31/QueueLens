<#
.SYNOPSIS
  Starts the QueueLens backend for local development.

.DESCRIPTION
  Loads .env (copied from .env.example), maps the docker-compose style variable
  names (POSTGRES_*, RABBITMQ_*) to the Spring Boot property placeholders
  (SPRING_DATASOURCE_*, SPRING_RABBITMQ_*), and runs the application with the
  dev profile against the local docker-compose services.

.EXAMPLE
  ./scripts/run-backend.ps1
#>
param(
    [string]$Profile = "dev"
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent $PSScriptRoot

# ---- Environment ------------------------------------------------------------
$envPath = Join-Path $repoRoot ".env"
if (-not (Test-Path $envPath)) {
    Write-Host ".env not found — copying .env.example (edit passwords as needed)." -ForegroundColor Yellow
    Copy-Item (Join-Path $repoRoot ".env.example") $envPath
}
Get-Content $envPath | Where-Object { $_ -match '^[A-Z_]+=' } | ForEach-Object {
    $pair = $_ -split '=', 2
    Set-Item -Path "env:$($pair[0])" -Value $pair[1]
}

# docker-compose variable names -> Spring placeholders (same mapping compose uses)
$env:SPRING_DATASOURCE_URL = "jdbc:postgresql://localhost:$($env:POSTGRES_PORT)/$($env:POSTGRES_DB)"
$env:SPRING_DATASOURCE_USERNAME = $env:POSTGRES_USER
$env:SPRING_DATASOURCE_PASSWORD = $env:POSTGRES_PASSWORD
$env:SPRING_RABBITMQ_USERNAME = $env:RABBITMQ_USER
$env:SPRING_RABBITMQ_PASSWORD = $env:RABBITMQ_PASSWORD
$env:SPRING_PROFILES_ACTIVE = $Profile

# ---- Toolchain -------------------------------------------------------------
if (-not $env:JAVA_HOME) {
    $candidates = @(
        "C:\Program Files\Eclipse Adoptium",
        "C:\Program Files\Java",
        "$env:USERPROFILE\.jdks"
    ) | ForEach-Object { Get-ChildItem $_ -Directory -ErrorAction SilentlyContinue } |
        Where-Object { $_.Name -match 'jdk-21|21\.' } | Select-Object -First 1
    if ($candidates) { $env:JAVA_HOME = $candidates.FullName }
}
if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) {
    $localMvn = "C:\tools\apache-maven-3.9.16\bin"
    if (Test-Path $localMvn) { $env:Path = "$localMvn;$env:Path" }
}

Write-Host "Starting QueueLens backend (profile=$Profile)..." -ForegroundColor Cyan
Write-Host "  DB  : $($env:SPRING_DATASOURCE_URL)" -ForegroundColor DarkGray
Set-Location (Join-Path $repoRoot "backend")
mvn "-DskipTests" spring-boot:run
