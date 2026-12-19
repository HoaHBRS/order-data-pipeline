"""Demo: Lauf + Wiederholungslauf der lokalen Pipeline.

Zeigt in einer temporären SQLite-Datenbank (die echte Datei
data/order_pipeline.db wird nicht angefasst):

1. Erster Lauf mit orders_2026-08-01.csv
2. Wiederholungslauf mit derselben Datei (Idempotenz: keine Änderungen)
3. Lauf mit orders_2026-08-02.csv (neue Daten + verspätete Zeile ORD-1001)

Aufruf aus dem Repo-Hauptordner:
    python3 scripts/demo_lauf_wiederholung.py
"""

import sqlite3
import sys
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_DIR))

from pipeline import (  # noqa: E402
    DATA_DIR,
    initialize_database,
    run_order_pipeline,
)

FILE_DAY_1 = DATA_DIR / "orders_2026-08-01.csv"
FILE_DAY_2 = DATA_DIR / "orders_2026-08-02.csv"


def print_header(title):
    print()
    print("=" * 70)
    print(title)
    print("=" * 70)


def print_summary(summary):
    for key, value in summary.items():
        print(f"  {key:<18} {value}")


def print_state(connection):
    orders = connection.execute(
        "SELECT order_id, status, updated_at FROM orders ORDER BY order_id"
    ).fetchall()
    rejected_count = connection.execute(
        "SELECT COUNT(*) FROM rejected_orders"
    ).fetchone()[0]
    watermark = connection.execute(
        "SELECT last_watermark FROM pipeline_state"
    ).fetchone()[0]
    runs = connection.execute(
        "SELECT run_id, status, changed_count, quarantined_count "
        "FROM pipeline_runs ORDER BY run_id"
    ).fetchall()

    print("  Tabelle orders:")
    for order_id, status, updated_at in orders:
        print(f"    {order_id}  {status:<10} {updated_at}")
    print(f"  Zeilen in rejected_orders: {rejected_count}")
    print(f"  Watermark: {watermark}")
    print("  pipeline_runs (run_id, status, changed, quarantined):")
    for run in runs:
        print(f"    {run}")


def run_step(connection, title, csv_path):
    print_header(title)
    print(f"  Datei: {csv_path.name}")
    summary = run_order_pipeline(connection, csv_path)
    print("  Ergebnis:")
    print_summary(summary)
    print_state(connection)
    return summary


def main():
    connection = sqlite3.connect(":memory:")

    try:
        initialize_database(connection)

        first = run_step(connection, "1) Erster Lauf", FILE_DAY_1)
        second = run_step(
            connection,
            "2) Wiederholungslauf mit derselben Datei",
            FILE_DAY_1,
        )
        run_step(connection, "3) Lauf mit der Datei vom nächsten Tag", FILE_DAY_2)

        print_header("Was man sieht")
        print(
            "  - Wiederholungslauf: changed_count="
            f"{second['changed_count']}, quarantined_count="
            f"{second['quarantined_count']} -> idempotent, keine Duplikate."
        )
        print(
            "  - Erster Lauf hat "
            f"{first['changed_count']} gültige Bestellungen geladen und "
            f"{first['quarantined_count']} in die Quarantäne geschrieben."
        )
        print(
            "  - Tag 2: ORD-1001 kommt mit älterem updated_at "
            "(2026-08-01T08:10:00) und bleibt deshalb PAID."
        )
        print(
            "    Das zeigt die bekannte Grenze: verspätete Daten werden "
            "im incremental-Lauf übersprungen."
        )
    finally:
        connection.close()


if __name__ == "__main__":
    main()
