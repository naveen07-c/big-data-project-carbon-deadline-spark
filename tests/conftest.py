"""Shared pytest configuration for BD-01.

Puts the repository root on sys.path so both lanes can do
``from contracts.interfaces import ...`` regardless of where pytest is
invoked from. Orchestrator-owned: lane workers must not edit this file.
"""
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))