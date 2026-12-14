import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Do NOT set COVERAGE_PROCESS_START here — that races with pytest-cov in the
# main process ("module previously imported, but not measured"). Integration
# tests set it explicitly in their subprocess env (see _env() helpers).

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())
