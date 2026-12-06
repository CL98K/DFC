# Collect task-32 restart evidence (monitor-supervised control plane).
# Run AFTER restart-stack.ps1.
# 副作用（审计 D06：旧版标题称只读，实际有三处非只读动作，此处如实声明）：
#   - 默认会 Stop-Process 杀掉 api python 子进程以观测退避（-NoKill 可跳过，第 3 节）；
#   - 走一遍 journal 删除流程：新建临时 workspace、移出成员、永久删除（第 4 节，需登录成功）；
#   - 在 -OutDir 下写一个 evidence 文本（唯一产物，末尾打印 WROTE <path>）。
# 不改代码、不改服务/注册表/配置。
# 退出码：0 = 全部判定 PASS/SKIP/WARN；1 = 至少一条 CHECK 为 FAIL（同时写出 evidence 文件）。
# Usage: powershell -NoProfile -ExecutionPolicy Bypass -File deploy/servicectl/windows/collect-restart-evidence.ps1
param(
    [string]$BaseUrl = "http://127.0.0.1:8899",
    [string]$OutDir = "deploy/evidence",
    [string]$JournalDir = "C:\ProgramData\dfc\journal",
    [string]$AdminAccount = "admin",
    [string]$AdminPassword = "Dfc#Admin2026",
    [int]$BackoffWindowSeconds = 60,
    [switch]$NoKill
)
$ErrorActionPreference = "Continue"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path
if (-not [System.IO.Path]::IsPathRooted($OutDir)) { $OutDir = Join-Path $repo $OutDir }
New-Item -ItemType Directory -Force $OutDir | Out-Null
$ts = Get-Date -Format "yyyyMMdd-HHmmss"
$out = Join-Path $OutDir "task32-restart-$ts.txt"
$script:lines = New-Object System.Collections.Generic.List[string]
function W([string]$s) { $script:lines.Add($s) | Out-Null }
function Dump([string]$title, [string]$body) { W "=== $title ==="; W $body; W "" }

# >>> b5-d06-verdict
# 判定表：每条结论都进 $script:checks，末尾据此给出 RESULT 与退出码（审计 D06：
# 旧版只把 FAIL 写进文本、默认仍 exit 0，脚本自身的失败无法被调用方感知）。
$script:checks = New-Object System.Collections.Generic.List[object]
function Check([string]$Name, [string]$State, [string]$Detail = "") {
    if (-not $script:checks) { $script:checks = New-Object System.Collections.Generic.List[object] }
    $script:checks.Add([pscustomobject]@{ Name = $Name; State = $State; Detail = $Detail }) | Out-Null
    $line = "CHECK $Name : $State"
    if ($Detail) { $line = "$line ($Detail)" }
    W $line
}
function Test-AllChecksPass {
    if (-not $script:checks) { return $true }
    return (@($script:checks | Where-Object { $_.State -eq "FAIL" }).Count -eq 0)
}
function Write-Summary {
    $all = $script:checks.ToArray()  # PS 5.1: @() 包 List[object] 会抛 ArgumentException
    $pass = @($all | Where-Object { $_.State -eq "PASS" }).Count
    $fail = @($all | Where-Object { $_.State -eq "FAIL" }).Count
    $skip = @($all | Where-Object { $_.State -eq "SKIP" }).Count
    $warn = @($all | Where-Object { $_.State -eq "WARN" }).Count
    W ""
    W ("SUMMARY checks={0} pass={1} fail={2} skip={3} warn={4}" -f $all.Count, $pass, $fail, $skip, $warn)
    if ($fail -gt 0) {
        W "RESULT: FAIL"
        foreach ($f in @($all | Where-Object { $_.State -eq "FAIL" })) {
            W ("  fail: {0} ({1})" -f $f.Name, $f.Detail)
        }
    } else { W "RESULT: PASS" }
}
# <<< b5-d06-verdict

function Invoke-Api {
    param([string]$Method, [string]$Path, [string]$Token, [object]$Body, [hashtable]$Headers)
    $h = @{}
    if ($Token) { $h["Authorization"] = "Bearer $Token" }
    if ($Headers) { foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] } }
    $p = @{ Uri = "$BaseUrl$Path"; Method = $Method; UseBasicParsing = $true; Headers = $h; TimeoutSec = 30 }
    if ($null -ne $Body) { $p["ContentType"] = "application/json"; $p["Body"] = ($Body | ConvertTo-Json -Depth 6) }
    try {
        $resp = Invoke-WebRequest @p
        return [pscustomobject]@{ Status = [int]$resp.StatusCode; Content = [string]$resp.Content }
    } catch {
        $resp = $_.Exception.Response
        if ($resp) {
            try { $sr = New-Object System.IO.StreamReader($resp.GetResponseStream()); $c = $sr.ReadToEnd() }
            catch { $c = $_.Exception.Message }
            return [pscustomobject]@{ Status = [int]$resp.StatusCode; Content = $c }
        }
        return [pscustomobject]@{ Status = 0; Content = $_.Exception.Message }
    }
}

function Get-DfcPythons {
    Get-CimInstance Win32_Process | Where-Object {
        $_.Name -eq "python.exe" -and $_.CommandLine -and $_.CommandLine -match "run_with_env\.py|-m dfc\."
    }
}
function Get-ConsoleListeners {
    $n = netstat -ano | Select-String ":8899\s+.*LISTENING"
    if (-not $n) { return @() }
    return @($n | ForEach-Object { ($_ -split '\s+')[-1] } | Sort-Object -Unique)
}
function Trunc-Sig([string]$line) {
    try {
        return [regex]::Replace($line, '("(?:sig|signature)"\s*:\s*")([A-Za-z0-9+/=]{24,})(")', {
            param($m)
            $v = $m.Groups[2].Value
            return $m.Groups[1].Value + $v.Substring(0, 12) + "..." + $v.Substring($v.Length - 12) + $m.Groups[3].Value
        })
    } catch { return $line }
}

W "task-32 restart evidence  ts=$ts  base=$BaseUrl"
W ""

# ---------- 1. process tree ----------
W "=== 1. process tree (python.exe: monitor + controls) ==="
$procs = @(Get-DfcPythons)
foreach ($p in $procs) { W ("{0} parent={1} :: {2}" -f $p.ProcessId, $p.ParentProcessId, $p.CommandLine) }
$mon = @($procs | Where-Object { $_.CommandLine -match "dfc\.cli\.monitor" }) | Select-Object -First 1
$controls = @($procs | Where-Object { $_.CommandLine -match "dfc\.app|dfc\.cli\.scheduler|dfc\.cli\.resource|dfc\.cli\.node_agent" })
if ($mon) {
    W "monitor_pid=$($mon.ProcessId)"
    $bad = @($controls | Where-Object { $_.ParentProcessId -ne $mon.ProcessId })
    if ($controls.Count -eq 4 -and $bad.Count -eq 0) { Check "monitor-is-parent-of-4-controls" "PASS" "controls=4" }
    else { Check "monitor-is-parent-of-4-controls" "FAIL" "controls=$($controls.Count) mismatched=$($bad.Count)" }
} else { Check "monitor-is-parent-of-4-controls" "FAIL" "monitor not found" }
$foreign = @(Get-CimInstance Win32_Process | Where-Object {
    $_.CommandLine -and $_.CommandLine -match "dfc\.worker|dfc\.report|cli\.worker|cli\.report"
})
Check "no-worker-report-processes" $(if ($foreign.Count -gt 0) { "FAIL" } else { "PASS" }) "foreign=$($foreign.Count)"
foreach ($f in $foreign) { W ("  foreign: {0} :: {1}" -f $f.ProcessId, $f.CommandLine) }
W ""

# ---------- 2. login + raw endpoint dumps ----------
W "=== 2. login and endpoint bodies ==="
$login = Invoke-Api -Method "POST" -Path "/api/v1/auth/login" -Body @{ account = $AdminAccount; password = $AdminPassword }
W "login_http=$($login.Status)"
$token = $null
try { $token = ($login.Content | ConvertFrom-Json).data.token } catch {}
if (-not $token) { W "FATAL: login failed"; W $login.Content; Check "login" "FAIL" "http=$($login.Status)" }
if ($token) {
    W "token_len=$($token.Length)"
    Check "login" "PASS" "http=$($login.Status)"
    foreach ($ep in @("/readyz", "/api/v1/readiness", "/api/v1/system-status/services", "/api/v1/system-status/dependencies")) {
        $r = Invoke-Api -Method "GET" -Path $ep -Token $token
        Dump "GET $ep http=$($r.Status)" $r.Content
    }
}

# ---------- 3. bounded backoff after killing the api python child ----------
W "=== 3. bounded backoff (kill api python, sample :8899 every 2s) ==="
if ($NoKill) {
    W "SKIP: NoKill switch set"
    Check "api-restarted-within-window" "SKIP" "NoKill"
} else {
$apiProc = @($procs | Where-Object { $_.CommandLine -match "-m dfc\.app" }) | Select-Object -First 1
if (-not $apiProc) {
    W "SKIP: api python process not found"
    Check "api-restarted-within-window" "SKIP" "api python not found"
} else {
    $oldPid = $apiProc.ProcessId
    W "kill_pid=$oldPid at $(Get-Date -Format 'HH:mm:ss.fff')"
    try { Stop-Process -Id $oldPid -Force -ErrorAction Stop; W "kill: ok" } catch { W "kill: FAIL $($_.Exception.Message)" }
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $prevListen = $null
    $transitions = 0
    $firstYes = $null
    $restartPids = @()
    while ($sw.Elapsed.TotalSeconds -lt $BackoffWindowSeconds) {
        $listeners = @(Get-ConsoleListeners)
        $cur = "no"
        if ($listeners.Count -gt 0) { $cur = "yes" }
        $curPids = @(Get-DfcPythons | Where-Object { $_.CommandLine -match "-m dfc\.app" } | ForEach-Object { $_.ProcessId })
        $t = $sw.Elapsed.TotalSeconds.ToString("0.0")
        W ("t={0}s listen={1} pids=[{2}] netstat=[{3}]" -f $t, $cur, ($curPids -join ","), ($listeners -join ","))
        if ($cur -ne $prevListen) {
            $transitions++
            if ($cur -eq "yes" -and $prevListen -eq "no" -and $firstYes -eq $null) { $firstYes = $t }
            $prevListen = $cur
        }
        foreach ($np in $curPids) { if ($np -ne $oldPid -and $restartPids -notcontains $np) { $restartPids += $np } }
        Start-Sleep -Seconds 2
    }
    W "backoff_summary: first_yes_at=$firstYes s, restart_pids=[$($restartPids -join ',')], listen_transitions=$transitions, window=$BackoffWindowSeconds s"
    Check "api-restarted-within-window" $(if ($null -ne $firstYes -and $restartPids.Count -gt 0) { "PASS" } else { "FAIL" }) "first_yes_at=$firstYes restart_pids=[$($restartPids -join ',')] window=$BackoffWindowSeconds"
}
}

# ---------- 4. journal deletion flow (temp workspace) ----------
W "=== 4. journal: temp workspace delete 202 -> completed ==="
if ($token) {
    $name = "task32-evidence-$ts"
    $created = Invoke-Api -Method "POST" -Path "/api/v1/workspaces" -Token $token -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } -Body @{ name = $name; direction = "datasource"; remark = "task32 evidence temp workspace" }
    W "create_http=$($created.Status)"
    $wsId = $null
    try { $d = $created.Content | ConvertFrom-Json; $wsId = $d.data.id } catch {}
    if (-not $wsId) { W "SKIP deletion flow: cannot parse workspace id"; W $created.Content; Check "workspace-delete-completed" "SKIP" "cannot parse workspace id" }
    else {
        W "workspace_id=$wsId"
        # creator is auto-added as a member; permanent delete requires an empty workspace
        $wsr = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/$wsId" -Token $token
        $wsEtag = $null; $permRev = $null
        try { $wsd = ($wsr.Content | ConvertFrom-Json).data; $wsEtag = $wsd.etag; $permRev = [int]$wsd.permission_revision } catch {}
        W "workspace_etag=$wsEtag permission_revision=$permRev"
        $mr = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/$wsId/members" -Token $token
        $mEtag = $null; $members = @()
        try { $md = ($mr.Content | ConvertFrom-Json).data; $mEtag = $md.etag; $members = @($md.items) } catch {}
        foreach ($m in $members) {
            if ($m.status -ne "active") { continue }
            $uid = $m.user_id
            $rmBody = @{ status = "removed"; module_actions = @{}; expected_permission_revision = $permRev }
            $rm = Invoke-Api -Method "PUT" -Path "/api/v1/workspaces/$wsId/members/$uid" -Token $token -Headers @{ "If-Match" = $mEtag; "Idempotency-Key" = [guid]::NewGuid().ToString() } -Body $rmBody
            W "member_remove http=$($rm.Status) uid=$uid"
            if ($rm.Status -ne 200) { Dump "member remove failed uid=$uid" $rm.Content }
            $mr2 = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/$wsId/members" -Token $token
            try { $mEtag = ($mr2.Content | ConvertFrom-Json).data.etag } catch {}
        }
        $wsr2 = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/$wsId" -Token $token
        try { $wsEtag = ($wsr2.Content | ConvertFrom-Json).data.etag } catch {}
        W "workspace_etag_before_delete=$wsEtag"
        $del = Invoke-Api -Method "DELETE" -Path "/api/v1/workspaces/$wsId" -Token $token -Headers @{ "If-Match" = $wsEtag; "Idempotency-Key" = [guid]::NewGuid().ToString() }
        W "delete_http=$($del.Status)"
        Dump "DELETE /api/v1/workspaces/$wsId" $del.Content
        $state = $null
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        while ($sw.Elapsed.TotalSeconds -lt 90) {
            $st = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/$wsId/deletion" -Token $token
            $state = $null
            try { $state = ($st.Content | ConvertFrom-Json).data.state } catch {}
            W ("poll t={0}s http={1} state={2}" -f $sw.Elapsed.TotalSeconds.ToString("0"), $st.Status, $state)
            if ($state -eq "completed" -or $state -eq "confirmed") { Dump "final deletion status" $st.Content; break }
            Start-Sleep -Seconds 2
        }
        if (-not ($state -eq "completed" -or $state -eq "confirmed")) { W "WARN: deletion not completed within 90s (state=$state)" }
        Check "workspace-delete-completed" $(if ($state -eq "completed" -or $state -eq "confirmed") { "PASS" } else { "FAIL" }) "state=$state"
        $after = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/$wsId" -Token $token
        W "get_after_delete_http=$($after.Status) (expect 404)"
        Check "get-after-delete-404" $(if ($after.Status -eq 404) { "PASS" } else { "FAIL" }) "http=$($after.Status)"
    }
} else { W "SKIP journal flow: no token"; Check "workspace-delete-completed" "SKIP" "no token" }
W ""

# ---------- 5. task-36: ws_4af67157726f after restart ----------
W "=== 5. task-36: ws_4af67157726f deletion state ==="
if ($token) {
    $r = Invoke-Api -Method "GET" -Path "/api/v1/workspaces/ws_4af67157726f/deletion" -Token $token
    Dump "GET /api/v1/workspaces/ws_4af67157726f/deletion http=$($r.Status)" $r.Content
    Check "ws_4af67157726f-deletion-readable" $(if ($r.Status -eq 200) { "PASS" } else { "FAIL" }) "http=$($r.Status)"
} else { W "SKIP: no token"; Check "ws_4af67157726f-deletion-readable" "SKIP" "no token" }
W ""

# ---------- 6. journal on-disk artifacts ----------
W "=== 6. journal files ($JournalDir) ==="
if (Test-Path $JournalDir) {
    $head = Join-Path $JournalDir "head.json"
    $recs = Join-Path $JournalDir "records.log"
    W ("head.json exists=" + (Test-Path $head) + " records.log exists=" + (Test-Path $recs))
    if (Test-Path $head) { W "head.json:"; W (Get-Content -LiteralPath $head -Raw) }
    if (Test-Path $recs) {
        W "records.log tail 2 (signature truncated 12+12):"
        foreach ($line in (Get-Content -LiteralPath $recs -Tail 2)) { W (Trunc-Sig $line) }
    }
} else { W "journal dir missing: $JournalDir" }
Check "journal-files" $(if (Test-Path $JournalDir) { "PASS" } else { "WARN" }) "dir=$JournalDir"

Write-Summary
$script:lines -join "`r`n" | Out-File -LiteralPath $out -Encoding utf8
Write-Output "WROTE $out"
if (-not (Test-AllChecksPass)) {
    $failed = @($script:checks | Where-Object { $_.State -eq "FAIL" } | ForEach-Object { $_.Name })
    Write-Output ("RESULT: FAIL checks=" + ($failed -join ","))
    exit 1
}
Write-Output "RESULT: PASS"
