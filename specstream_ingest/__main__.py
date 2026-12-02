"""python -m specstream_ingest /data/grants   live, no key: the list's count and its free sample as warehouse records."""

import sys

from .lists import describe, fetch_rows, records

page = sys.argv[1] if len(sys.argv) > 1 else "/data/grants"
info = describe(page)
rows = fetch_rows(page)
print(f"{info['title']}: {info['rows']:,} rows. Fetched {len(rows)} free sample rows.")
for _, row_id, payload in records(page, rows)[:3]:
    print(row_id, payload[:120])
