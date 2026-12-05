param([switch]$KillOnly)
$ErrorActionPreference = "Continue"
schtasks /end /tn DFC-WSL-TestAPI | Out-Null
Start-Sleep -Seconds 1
$procs = Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object { $_.CommandLine -like '*--port 7889*' }
foreach ($p in $procs) { Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }
Start-Sleep -Seconds 1
$left = @(Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object { $_.CommandLine -like '*--port 7889*' })
"REMAIN $($left.Count)"
if ($KillOnly) { exit 0 }
schtasks /run /tn DFC-WSL-TestAPI | Out-Null
$ok = $false
for ($i = 0; $i -lt 30; $i++) {
  Start-Sleep -Milliseconds 700
  try {
    $r = Invoke-WebRequest -Uri "https://127.0.0.1:7889/healthz" -SkipCertificateCheck -TimeoutSec 2 -UseBasicParsing
    if ($r.StatusCode -eq 200) { $ok = $true; break }
  } catch {}
}
"HEALTH_OK $ok"
$inst = @(Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object { $_.CommandLine -like '*--port 7889*' })
"INSTANCES $($inst.Count) :: $(($inst | ForEach-Object { $_.ProcessId }) -join ',')"
$listen = (Get-NetTCPConnection -LocalPort 7889 -State Listen -ErrorAction SilentlyContinue)
"LISTEN $($listen.Count) pid=$(($listen | ForEach-Object { $_.OwningProcess }) -join ',')"
