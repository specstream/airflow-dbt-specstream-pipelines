"""SpecStream ready lists as pipeline input.

    describe("/data/grants")                         no key: title, rows, columns, period, last update
    fetch_rows("/data/grants", max_cents=0)          no key or max_cents=0: the 10 newest rows, free
    fetch_rows("/data/grants", max_cents=300, since="2026-11-25")   key: rows dated since then, up to $3
    records("/data/grants", rows)                    rows as (page, row_id, payload JSON) ready for any warehouse

`fetch_rows` reads SPECSTREAM_API_KEY (Agents & API at https://specstream.ai/workspace) and never spends more than
max_cents. A row costs 5 cents the first time your account takes it; a row it had comes again free.
"""

from __future__ import annotations

import hashlib
import json
import os
import urllib.error
import urllib.parse
import urllib.request

API = "https://api.specstream.ai"
USER_AGENT = "airflow-dbt-specstream-pipelines/1.0"


class SpecStreamError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


def _call(path: str, params: dict, key: str = "") -> dict:
    query = urllib.parse.urlencode({k: v for k, v in params.items() if v not in (None, "", False)})
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    request = urllib.request.Request(f"{API}{path}?{query}", headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=90) as reply:
            return json.load(reply)
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8", "replace")
        try:
            detail = json.loads(body).get("error")
            message = detail.get("message") if isinstance(detail, dict) else detail
        except (ValueError, AttributeError):
            message = None
        raise SpecStreamError(error.code, message or body[:200]) from None


def _clean(reply: dict) -> list[dict]:
    """Rows as dicts with the list's own column names. The row's date stays as _date (it may be null)."""
    columns = reply.get("columns") or []
    out = []
    for row in reply.get("rows") or []:
        if isinstance(row, list):
            row = dict(zip(columns, row))
        out.append({k: v for k, v in row.items() if k == "_date" or not k.startswith("_")})
    return out


def describe(page: str) -> dict:
    return _call("/v1/data/lists", {"page": page})


def fetch_rows(page: str, max_cents: int = 0, since: str = "", new_only: bool = False, key: str | None = None) -> list[dict]:
    """With no key or max_cents=0: the list's 10 newest rows, free. Otherwise rows dated on or after `since`
    (default: the last 7 days), oldest first, up to max_cents. A row the key had comes again free, so leave
    new_only off in a pipeline: with it on, rows fetched by a run whose load then failed would never come back."""
    key = key if key is not None else os.environ.get("SPECSTREAM_API_KEY", "")
    if not key or max_cents <= 0:
        return _clean(_call("/v1/data/lists/sample", {"page": page}))
    params = {"page": page, "since": since, "limit": 100, "new_only": "true" if new_only else ""}
    out: list[dict] = []
    spent, cursor = 0, ""
    while spent < max_cents:
        try:
            reply = _call("/v1/data/lists/rows", {**params, "max_cents": max_cents - spent, "cursor": cursor}, key)
        except SpecStreamError as error:
            if error.status == 402 and out:  # the next page costs more than what is left of max_cents
                break
            raise
        out.extend(_clean(reply))
        spent += reply.get("price_cents") or 0
        cursor = reply.get("next_cursor") or ""
        if not cursor:
            break
    return out


def records(page: str, rows: list[dict]) -> list[tuple[str, str, str]]:
    """(page, row_id, payload) per row. row_id is a hash of the row's values, so a load can skip rows it holds."""
    out = []
    for row in rows:
        payload = json.dumps(row, sort_keys=True, ensure_ascii=False)
        out.append((page, hashlib.sha256(f"{page}\n{payload}".encode()).hexdigest()[:32], payload))
    return out

