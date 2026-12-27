# Keeps the two 15-minute dummy bot programs running. Dummy bets only: no wallet, no orders.
# Windows checks every 15 minutes that they are on. They run only while you are signed in.
# To stop them:  'PolymarketFastDummyBets','PolymarketStreamDummyBets' | ForEach-Object { Stop-ScheduledTask $_; Unregister-ScheduledTask $_ }
$here   = $PSScriptRoot
$python = Join-Path $env:LOCALAPPDATA 'polymarket-tracker\venv\Scripts\pythonw.exe'
if (-not (Test-Path $python)) { throw "Python setup not found: $python" }
$start = (Get-Date).AddMinutes(1)
foreach ($job in @{ Name = 'PolymarketFastDummyBets'; File = 'fast.py' }, @{ Name = 'PolymarketStreamDummyBets'; File = 'stream.py' }) {
  Register-ScheduledTask -Force -TaskName $job.Name `
    -Action   (New-ScheduledTaskAction -Execute $python -Argument "`"$here\$($job.File)`"" -WorkingDirectory $here) `
    -Trigger  (New-ScheduledTaskTrigger -Once -At $start -RepetitionInterval (New-TimeSpan -Minutes 15)) `
    -Settings (New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero)) `
    -Description 'Polymarket 15-minute dummy bets from public prices. No login, no wallet, no orders.'
}
