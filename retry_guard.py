"""Read the restored snapshot, independent of shallow Git history."""
import sqlite3
from pathlib import Path
from datetime import datetime,timezone

def complete_today(path):
    path=Path(path)
    if not path.exists(): return False
    try:
        with sqlite3.connect(path.resolve().as_uri()+'?mode=ro&immutable=1',uri=True) as c:
            return c.execute('SELECT max(snapshot_date) FROM variant_snapshots').fetchone()[0]==datetime.now(timezone.utc).date().isoformat()
    except sqlite3.DatabaseError: return False

if __name__=='__main__':
    raise SystemExit(0 if complete_today('bash_mens.db') else 1)
