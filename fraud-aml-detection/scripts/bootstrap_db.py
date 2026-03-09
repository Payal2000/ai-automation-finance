"""
Run Alembic migrations to create/update the database schema.
Usage: python scripts/bootstrap_db.py
"""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent


def main():
    print("Running Alembic migrations...")
    result = subprocess.run(
        [
            sys.executable, "-m", "alembic",
            "--config", str(ROOT / "src/db/migrations/alembic.ini"),
            "upgrade", "head",
        ],
        cwd=str(ROOT),
        capture_output=False,
    )
    if result.returncode != 0:
        print("Migration failed.")
        sys.exit(1)
    print("Migrations complete.")


if __name__ == "__main__":
    main()
