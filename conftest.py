"""Pytest path bootstrap.

Ensures the project root is importable so hidden/extended test modules can
``import sim_core`` / ``import app`` regardless of the invocation directory.
Running under ``python -m unittest discover`` does not need this file.
"""

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
