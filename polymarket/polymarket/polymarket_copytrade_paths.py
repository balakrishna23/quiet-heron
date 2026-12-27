"""
Central path constants for all copytrade daemons (now unified under agents/polymarket/).

Data and logs stay in agents/copytrade/ (too large to move); code lives here.
"""
from pathlib import Path

_HERE: Path = Path(__file__).resolve().parent          # agents/polymarket/
_CT_ROOT: Path = _HERE.parent / "copytrade"            # agents/copytrade/

DATA: Path = _CT_ROOT / "data"
LOGS: Path = _CT_ROOT / "logs"

DATA.mkdir(parents=True, exist_ok=True)
LOGS.mkdir(parents=True, exist_ok=True)

__all__ = ["DATA", "LOGS"]
