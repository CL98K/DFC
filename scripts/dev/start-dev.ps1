<#
.SYNOPSIS
  Start the DFC API on the local dev machine and serve the built front end (web\dist).

.DESCRIPTION
  Single process, no admin rights, no service install. The API serves both
  /api/v1/* and the SPA in web/dist (see dfc/app.py). Long-running: leave the
  window open, Ctrl+C stops it.

  Secrets are NOT stored in this file. DFC_SECRET_KEY is read from
  <repo>\TEMP\dfc-dev.env (git-ignored, created on first run with a random
  32-byte base64 key). Nothing here is committed or logged.

.EXAMPLE
  powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-dev.ps1
  powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-dev.ps1 -Port 8899
#>
param(
  [int]$Port = 8899,
  [string]$Dsn = "postgresql://postgres:111111@127.0.0.1:5432/dfc",
  [string]$LogLevel = "INFO",
  [string]$Python = "python"
)

$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Set-Location $RepoRoot

# --- project-local temp dir (keeps %TEMP% out of the picture) --------------
$TempRoot = Join-Path $RepoRoot "TEMP"
$LogDir = Join-Path $RepoRoot "logs"
New-Item -ItemType Directory -Force -Path $TempRoot, $LogDir | Out-Null
$env:TEMP = $TempRoot
$env:TMP = $TempRoot
$env:TMPDIR = $TempRoot

# --- dev secrets: read once, generate if absent (never in git) -------------
$EnvFile = Join-Path $TempRoot "dfc-dev.env"
$SecretKey = $null
if (Test-Path $EnvFile) {
  foreach ($line in Get-Content -Encoding UTF8 $EnvFile) {
    if ($line -match '^\s*DFC_SECRET_KEY\s*=\s*(\S+)\s*$') { $SecretKey = $Matches[1] }
  }
}
if (-not $SecretKey) {
  $bytes = New-Object byte[] 32
  [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
  $SecretKey = [Convert]::ToBase64String($bytes)
  Set-Content -Encoding UTF8 -Path $EnvFile -Value "DFC_SECRET_KEY=$SecretKey"
  Write-Host "[dev] generated DFC_SECRET_KEY -> TEMP\dfc-dev.env"
}

# --- runtime environment (dev: local bus, loopback data sources allowed) ---
$env:PYTHONPATH = "."
$env:PYTHONIOENCODING = "utf-8"
$env:DFC_ENV = "dev"
$env:DFC_DB_DSN = $Dsn
$env:DFC_BUS = "local"
$env:DFC_SECRET_KEY = $SecretKey
$env:DFC_HOST = "127.0.0.1"
$env:DFC_PORT = "$Port"
$env:DFC_LOG_LEVEL = $LogLevel
$env:DFC_ALLOW_LOOPBACK_TARGETS = "127.0.0.1,localhost,::1"
# One state dir per target database: switching DSNs without isolating it makes the
# control-plane log writer resend an old sequence number (see docs/impl differences ledger).
$env:DFC_SERVICE_LOG_STATE_DIR = (Join-Path $LogDir "control-log-state-dfc")

Write-Host "[dev] DFC_ENV=$($env:DFC_ENV) DSN=$Dsn"
Write-Host "[dev] API + SPA -> http://127.0.0.1:$Port  (log: logs\dfc-api.log)"

# Do NOT redirect stdout/stderr to logs\dfc-api.log: dfc.app.setup_logging already
# owns that file (DailySizeRotatingFileHandler). Two writers on the same file made
# every request log "--- Logging error --- PermissionError: logs\dfc-api.log"
# whenever the handler reopened the file for rotation.
# Run through cmd.exe: PowerShell's native stderr handling would surface every log
# line as an error record and abort under $ErrorActionPreference = "Stop"; the inner
# "2>&1" merges python's stderr into cmd's stdout so PowerShell only sees text.
& cmd /c "`"$Python`" -m dfc.app --port $Port --log-level $LogLevel 2>&1"
exit $LASTEXITCODE
