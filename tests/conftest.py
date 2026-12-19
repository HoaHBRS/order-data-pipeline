import sqlite3
import sys
from pathlib import Path

import pytest

REPO_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_DIR))

from pipeline import initialize_database  # noqa: E402


@pytest.fixture
def connection():
    """Leere In-Memory-Datenbank mit allen Tabellen der Pipeline."""
    db = sqlite3.connect(":memory:")
    initialize_database(db)
    yield db
    db.close()
