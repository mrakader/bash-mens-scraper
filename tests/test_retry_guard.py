import tempfile,sqlite3,unittest
from pathlib import Path
from datetime import datetime,timezone
from retry_guard import complete_today
class Guard(unittest.TestCase):
    def test_snapshot_date_not_shallow_git_history(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'db';self.assertFalse(complete_today(p))
            with sqlite3.connect(p) as c:
                c.execute('CREATE TABLE variant_snapshots(snapshot_date TEXT)')
                c.execute("INSERT INTO variant_snapshots VALUES ('2000-01-01')")
            self.assertFalse(complete_today(p))
            with sqlite3.connect(p) as c:c.execute('INSERT INTO variant_snapshots VALUES (?)',(datetime.now(timezone.utc).date().isoformat(),))
            self.assertTrue(complete_today(p))
