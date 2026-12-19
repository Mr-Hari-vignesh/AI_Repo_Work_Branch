param([Parameter(Mandatory)][string[]]$Files, [string]$Profile = 'hackathon', [string]$Wh = '53ec8553d4e9b911')
# Runs .sql files statement by statement on a Databricks SQL warehouse via the Statement Execution API.
# Statements end with ';' at end of line; BEGIN ... END scripting blocks are kept together.
$ErrorActionPreference = 'Continue'
foreach ($file in $Files) {
  $stmts = @(); $cur = @(); $depth = 0
  foreach ($line in (Get-Content $file)) {
    if ($line -match '^\s*--' -or -not $line.Trim()) { continue }
    $cur += $line
    if ($line -match '^\s*BEGIN\s*$') { $depth++ }
    if ($line -match '^\s*END\s*;?\s*$' -and $depth -gt 0) { $depth-- ; if ($depth -eq 0) { $stmts += ($cur -join "`n").TrimEnd(';'); $cur = @() }; continue }
    if ($depth -eq 0 -and $line -match ';\s*$') { $stmts += (($cur -join "`n") -replace ';\s*$', ''); $cur = @() }
  }
  if ($cur.Count) { $stmts += ($cur -join "`n") }
  Write-Output "== $file ($($stmts.Count) statements)"
  foreach ($s in $stmts) {
    $body = @{ warehouse_id = $Wh; catalog = 'hari_vignesh'; schema = 'de007'; statement = $s; wait_timeout = '50s'; format = 'JSON_ARRAY'; disposition = 'INLINE' } | ConvertTo-Json -Compress
    $bf = Join-Path $env:TEMP ("dbx_" + [guid]::NewGuid() + '.json'); [IO.File]::WriteAllText($bf, $body)
    $r = databricks api post /api/2.0/sql/statements -p $Profile --json "@$bf" 2>&1 | Out-String | ConvertFrom-Json; Remove-Item $bf
    $t = 0; while ($r.status.state -in 'PENDING', 'RUNNING' -and $t -lt 120) { Start-Sleep 4; $t++; $r = databricks api get "/api/2.0/sql/statements/$($r.statement_id)" -p $Profile 2>&1 | Out-String | ConvertFrom-Json }
    $head = ($s.Trim() -split "`n")[0]; if ($head.Length -gt 90) { $head = $head.Substring(0, 90) }
    if ($r.status.state -ne 'SUCCEEDED') { Write-Output "FAILED: $head`n  $($r.status.error.message)"; exit 1 }
    $res = ''; if ($r.result.data_array) { $res = ' -> ' + (($r.result.data_array | Select-Object -First 3 | ForEach-Object { $_ -join '|' }) -join ' ; ') }
    Write-Output "ok: $head$res"
  }
}

