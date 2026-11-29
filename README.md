
Round15 retry guard reads max(snapshot_date) from the restored DB read-only/immutable and compares UTC today, OR accepts the original daily scrape date subject. It does not infer file dates from shallow Git history.

## 15:00 retry guard

The retry skips when the latest committed DB already has today's snapshot date (or the last commit is `daily scrape YYYY-MM-DD`). It keys on snapshot *presence*, not completeness — the same as the original guard — because the existing health gate only publishes healthy days.
