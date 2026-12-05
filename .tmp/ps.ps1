Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like '*dfc*' } | Select-Object ProcessId, CommandLine | Format-Table -AutoSize -Wrap
