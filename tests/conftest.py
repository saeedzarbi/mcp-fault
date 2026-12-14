import asyncio
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

# Enable coverage.py in subprocesses spawned by integration tests (proxy CLI).
# Force (don't setdefault) so a parent shell without coverage still gets subprocess tracing.
os.environ["COVERAGE_PROCESS_START"] = str(ROOT / "pyproject.toml")

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
