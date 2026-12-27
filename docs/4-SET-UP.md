# Set-up on a new Windows PC

Everything here uses pretend money. You need Python 3.11 for the bots and Python 3.12 for the old engine's tests.

## The dummy bots

In PowerShell, from the project folder:

```powershell
$home1 = "$env:LOCALAPPDATA\polymarket-tracker"
py -3.11 -m venv "$home1\venv"
& "$home1\venv\Scripts\python.exe" -m pip install -r research\requirements.txt
```

**Bring the records across.** Copy the whole `%LOCALAPPDATA%\polymarket-tracker` folder, except `venv`, from the old PC. It holds the bets and the learner's lesson book, which are not on GitHub. Without the lesson book the daily tracker cannot finish its learning step.

Then start them:

```powershell
powershell -ExecutionPolicy Bypass -File research\slow-market-test\schedule.ps1
powershell -ExecutionPolicy Bypass -File research\fast-test\schedule.ps1
```

**Run them on one PC only.** Two PCs would each keep their own score.

## Is it working?

- Open `research\live-test\live.html` and `research\fast-test\stream.html`. The time at the top should be recent.
- The logs are in `%LOCALAPPDATA%\polymarket-tracker`: `live-log.txt`, `fast-log.txt`, `stream-log.txt`.

If Polymarket's price feed does not open on your internet connection, stop there. The bots must not be made to work around a block.

## Stop them

```powershell
'PolymarketPracticeTracker','PolymarketLiveDummyBets','PolymarketFastDummyBets','PolymarketStreamDummyBets' |
  ForEach-Object { Stop-ScheduledTask $_; Unregister-ScheduledTask $_ -Confirm:$false }
```

## Run the checks

Each folder in `research/` has its own tests. Run them from inside the folder: `python -m pytest -q`. The old engine's tests are explained in the [README](../README.md).
