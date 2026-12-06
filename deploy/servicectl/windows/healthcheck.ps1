# DFC 健康检查（可给运维/定时任务用）。只读，不改状态。
# 检查项：
#   1. GET /healthz 200 且 ok=true
#   2. GET /readyz 200
#   3. NATS /varz：auth_required=true, tls_required=true
#   4. 给了口令时：admin 登录 -> /api/v1/readiness ready=true 且 blocked_reasons 空、
#      roles 全部 active；/api/v1/system-status/services 五项 liveness=alive/readiness=ready
# 口令来源：-Password 或环境变量 DFC_HEALTHCHECK_PASSWORD（不写命令行、不回显）。
# 退出码：0 全 PASS、1 有 FAIL、2 用法/参数错误、3 未完成（未鉴权：未提供口令时 readiness/services 未校验，不得当作通过）
param(
    [string]$BaseUrl = "http://127.0.0.1:8899",
    [string]$NatsVarz = "http://127.0.0.1:8222/varz",
    [string]$Account = "admin",
    [string]$Password = $env:DFC_HEALTHCHECK_PASSWORD
)
$ErrorActionPreference = "Stop"
$script:failed = 0
$script:skipped = $false  # 未鉴权时只报 SKIP，退出码 3（审计 D08）
function Pass([string]$msg) { Write-Output ("PASS  " + $msg) }
function Fail([string]$msg) { Write-Output ("FAIL  " + $msg); $script:failed++ }

try {
    $h = Invoke-RestMethod -Uri "$BaseUrl/healthz" -TimeoutSec 5
    if ($h.ok -eq $true) { Pass "healthz ok ($($h.role)/$($h.instance))" } else { Fail "healthz ok 不为 true: $($h | ConvertTo-Json -Compress)" }
} catch { Fail "healthz 不可达: $($_.Exception.Message)" }

try {
    $r = Invoke-WebRequest -Uri "$BaseUrl/readyz" -TimeoutSec 5 -UseBasicParsing
    if ($r.StatusCode -eq 200) { Pass "readyz 200" } else { Fail "readyz $($r.StatusCode)" }
} catch { Fail "readyz 失败: $($_.Exception.Message)" }

try {
    $v = Invoke-RestMethod -Uri $NatsVarz -TimeoutSec 5
    if ($v.auth_required -eq $true -and $v.tls_required -eq $true) {
        Pass "NATS auth+tls required (version $($v.version), server $($v.server_name))"
    } else { Fail "NATS 未同时要求 auth/tls: auth=$($v.auth_required) tls=$($v.tls_required)" }
} catch { Fail "NATS varz 不可达: $($_.Exception.Message)" }

if ($Password) {
    try {
        $body = @{ account = $Account; password = $Password } | ConvertTo-Json
        $login = Invoke-RestMethod -Uri "$BaseUrl/api/v1/auth/login" -Method Post -ContentType "application/json" -Body $body -TimeoutSec 10
        $token = $login.data.token
        if (-not $token) { Fail "登录 200 但缺 token" } else { Pass "admin 登录 200 (token len $($token.Length))" }
        $hdr = @{ Authorization = "Bearer $token" }
        $readyOk = $false
        try {
            $rd = Invoke-RestMethod -Uri "$BaseUrl/api/v1/readiness" -Headers $hdr -TimeoutSec 10
            $d = $rd.data
            $readyOk = $true
        } catch {
            # 非 2xx（如 503）要打印服务端 blocked_reasons 原文，而不是只给 HTTP 状态
            $resp = $_.Exception.Response
            $code = if ($resp) { [int]$resp.StatusCode } else { 0 }
            $txt = $_.ErrorDetails.Message
            if (-not $txt -and $resp) {
                $sr = New-Object IO.StreamReader($resp.GetResponseStream()); $txt = $sr.ReadToEnd()
            }
            Write-Host ("FAIL  readiness HTTP {0}: {1}" -f $code, $txt) -ForegroundColor Red
            $script:failed++
        }
        if ($readyOk) {
            if ($d.ready -eq $true -and @($d.blocked_reasons).Count -eq 0) { Pass "readiness ready=true, blocked_reasons=[]" }
            else { Fail ("readiness ready={0} blocked={1}" -f $d.ready, (($d.blocked_reasons) -join ",")) }
        }
        if ($readyOk) {
            $roleList = @($d.roles)
            $inactive = @($roleList | Where-Object { $_.state -ne "active" })
            if ($roleList.Count -eq 0) {
                Fail "readiness 未返回任何 roles（无法证明有活跃角色，审计 D08）"
            } elseif ($inactive.Count -eq 0) { Pass ("roles 全部 active: " + (($roleList | ForEach-Object { $_.role }) -join ",")) }
            else { Fail ("roles 非 active: " + (($inactive | ForEach-Object { "$($_.role)=$($_.state)" }) -join ",")) }
        }
        $sv = Invoke-RestMethod -Uri "$BaseUrl/api/v1/system-status/services" -Headers $hdr -TimeoutSec 10
        $items = @($sv.data.items)
        $bad = @($items | Where-Object { $_.liveness -ne "alive" -or $_.readiness -ne "ready" -or $_.stale -eq $true })
        if ($items.Count -eq 0) {
            Fail "system-status/services 未返回任何组件（无法证明各组件 alive/ready，审计 D08）"
        } elseif ($bad.Count -eq 0) { Pass ("services 全部 alive/ready 且非 stale: " + (($items | ForEach-Object { $_.component }) -join ",")) }
        else { Fail ("services 异常: " + (($bad | ForEach-Object { "$($_.component)=$($_.liveness)/$($_.readiness)/stale=$($_.stale)" }) -join ";")) }
    } catch { Fail "鉴权检查失败: $($_.Exception.Message)" }
} else {
    Write-Output "SKIP  未提供 DFC_HEALTHCHECK_PASSWORD，跳过 readiness/services 深度检查"
    $script:skipped = $true
}

if ($script:failed -gt 0) {
    Write-Host ("RESULT: FAIL ({0} 项)" -f $script:failed) -ForegroundColor Red
    exit 1
}
if ($script:skipped) {
    # 未鉴权=readiness/services 未校验，不能对外宣称通过（审计 D08）
    Write-Output "RESULT: SKIP (未鉴权：readiness/services 未校验，不得据此宣称通过)"
    exit 3
}
Write-Output "RESULT: PASS"
exit 0
