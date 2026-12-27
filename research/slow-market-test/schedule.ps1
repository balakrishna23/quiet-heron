# Sets up two Windows tasks. Dummy bets only: no wallet, no orders.
#   PolymarketPracticeTracker  every day at 18:45: new public data, mark answers, learn again
#   PolymarketLiveDummyBets    every 10 minutes from 27 December 2026, 19:00: live dummy bets
# Both run only while you are signed in and online. To stop them:
#   Unregister-ScheduledTask -TaskName PolymarketPracticeTracker, PolymarketLiveDummyBets
$here   = $PSScriptRoot
$live   = Join-Path (Split-Path $here) 'live-test'
$python = Join-Path $env:LOCALAPPDATA 'polymarket-tracker\venv\Scripts\pythonw.exe'
if (-not (Test-Path $python)) { throw "Python setup not found: $python" }
$common = @{ StartWhenAvailable = $true; RunOnlyIfNetworkAvailable = $true; AllowStartIfOnBatteries = $true; DontStopIfGoingOnBatteries = $true; MultipleInstances = 'IgnoreNew' }

Register-ScheduledTask -Force -TaskName 'PolymarketPracticeTracker' `
  -Action   (New-ScheduledTaskAction -Execute $python -Argument "`"$here\weekly.py`"" -WorkingDirectory $here) `
  -Trigger  (New-ScheduledTaskTrigger -Daily -At 18:45) `
  -Settings (New-ScheduledTaskSettingsSet @common -ExecutionTimeLimit (New-TimeSpan -Hours 3)) `
  -Description 'Polymarket practice tracker: marks dummy bets from public data and learns. No wallet, no orders.'

Register-ScheduledTask -Force -TaskName 'PolymarketLiveDummyBets' `
  -Action   (New-ScheduledTaskAction -Execute $python -Argument "`"$live\live.py`"" -WorkingDirectory $live) `
  -Trigger  (New-ScheduledTaskTrigger -Once -At ([datetime]'2026-12-27T19:00:00') -RepetitionInterval (New-TimeSpan -Minutes 10)) `
  -Settings (New-ScheduledTaskSettingsSet @common -ExecutionTimeLimit (New-TimeSpan -Minutes 9)) `
  -Description 'Polymarket live dummy bets from public prices. No login, no wallet, no orders.'
