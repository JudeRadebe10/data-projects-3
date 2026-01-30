#!/usr/bin/env python3
"""
API Data Extraction Pipeline (human-friendly)
---------------------------------------------
- Auth via Bearer token or API key (env vars).
- Pagination (page/per_page) OR cursor-based.
- Backoff retries for 429/5xx; polite pauses.
- Incremental loads with a simple watermark file.
- JSON normalization -> DataFrame -> CSV/Parquet.
- Optional: to_sql if you add SQLAlchemy.

Usage examples:
  export API_TOKEN="secret"
  python api_pipeline.py \
    --base_url https://api.example.com \
    --endpoint /v1/customers \
    --output ./data/customers.parquet \
    --params "status=active" \
    --per_page 500 \
    --data_path "data.items"

  # Cursor pagination:
  python api_pipeline.py \
    --base_url https://api.example.com \
    --endpoint /v2/events \
    --output ./data/events.csv \
    --format csv \
    --next_key next_cursor \
    --data_path "data"
"""

from __future__ import annotations
import os
import time
import argparse
import logging
from pathlib import Path
from typing import Dict, Any, List, Optional
import requests
import pandas as pd
from requests.adapters import HTTPAdapter, Retry
from urllib.parse import urljoin

# ----------------- Edit here for your API's auth/header shape -----------------
def build_headers(token_env: str = "API_TOKEN", api_key_env: str = "API_KEY") -> Dict[str, str]:
    """
    Looks for either a Bearer token or an API key. Set one of:
      export API_TOKEN="..."
      export API_KEY="..."
    Modify this if your API needs custom headers.
    """
    token = os.getenv(token_env, "")
    api_key = os.getenv(api_key_env, "")
    headers: Dict[str, str] = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if api_key and "Authorization" not in headers:
        headers["X-API-Key"] = api_key
    return headers
# ------------------------------------------------------------------------------

def setup_logging(log_dir: Path) -> None:
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.FileHandler(log_dir / "api_pipeline.log"), logging.StreamHandler()]
    )

def create_session(timeout: int = 30) -> requests.Session:
    """
    Session with retry/backoff for common transient errors.
    """
    session = requests.Session()
    retries = Retry(
        total=5,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
        raise_on_status=False
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    # Enforce a default timeout everywhere.
    original = session.request
    def with_timeout(method, url, **kwargs):
        kwargs.setdefault("timeout", timeout)
        return original(method, url, **kwargs)
    session.request = with_timeout
    return session

def get_watermark(path: Path) -> Optional[str]:
    return path.read_text(encoding="utf-8").strip() if path.exists() else None

def set_watermark(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")

def fetch_paginated(
    session: requests.Session,
    base_url: str,
    endpoint: str,
    params: Dict[str, Any],
    headers: Dict[str, str],
    page_param: str,
    per_page_param: str,
    per_page: int,
    data_path: List[str],
    next_key: Optional[str] = None
) -> List[Dict[str, Any]]:
    """
    Supports two patterns:
      1) page/per_page (increment page until fewer items returned)
      2) cursor-based if `next_key` key is present in the response root

    `data_path` is the JSON key path to the list of items, e.g., ["data","items"].
    """
    results: List[Dict[str, Any]] = []
    from urllib.parse import urljoin
    url = urljoin(base_url.rstrip("/") + "/", endpoint.lstrip("/"))
    params = params.copy()
    params[per_page_param] = per_page
    page = 1
    cursor = None

    while True:
        if next_key:
            if cursor:
                params["cursor"] = cursor
        else:
            params[page_param] = page

        resp = session.get(url, params=params, headers=headers)
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "2"))
            logging.warning(f"429 Too Many Requests. Sleeping {retry_after}s...")
            time.sleep(retry_after)
            continue

        resp.raise_for_status()
        payload = resp.json()

        # Walk the data_path to get the array of items
        node: Any = payload
        for key in data_path:
            node = (node or {}).get(key, [])
        items = node if isinstance(node, list) else []
        results.extend(items)
        logging.info(f"Fetched {len(items)} items (total={len(results)})")

        if next_key:
            cursor = payload.get(next_key)
            if not cursor:
                break
        else:
            if len(items) < per_page:
                break
            page += 1

        time.sleep(0.2)
    return results

def normalize(records: List[Dict[str, Any]]) -> pd.DataFrame:
    if not records:
        return pd.DataFrame()
    df = pd.json_normalize(records, sep="_")
    # Optional: convert common date fields automatically
    for col in df.columns:
        if any(k in col.lower() for k in ["date", "time", "updated", "created"]):
            try:
                df[col] = pd.to_datetime(df[col], errors="ignore")
            except Exception:
                pass
    return df

def write_output(df: pd.DataFrame, out_path: Path, fmt: str = "parquet") -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if fmt.lower() == "csv":
        df.to_csv(out_path, index=False)
    else:
        df.to_parquet(out_path, index=False)
    logging.info(f"Wrote {len(df)} row(s) to {out_path}")

def maybe_update_watermark(df: pd.DataFrame, wm_file: Path) -> None:
    """
    If the data contains a plausible 'updated' column, update watermark.
    Adjust column name below to match your API.
    """
    for candidate in ["updated_at", "last_updated", "modified_at", "timestamp"]:
        if candidate in df.columns:
            latest = str(df[candidate].max())
            set_watermark(wm_file, latest)
            logging.info(f"Updated watermark -> {latest} (from {candidate})")
            return

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base_url", required=True)
    ap.add_argument("--endpoint", required=True)
    ap.add_argument("--output", required=True, help="Output path (.parquet or .csv)")
    ap.add_argument("--format", default="parquet", choices=["parquet", "csv"])
    ap.add_argument("--params", default="", help="key1=val1&key2=val2")
    ap.add_argument("--token_env", default="API_TOKEN")
    ap.add_argument("--api_key_env", default="API_KEY")
    ap.add_argument("--logs", default="./logs")
    ap.add_argument("--watermark_file", default="./state/watermark.txt")
    ap.add_argument("--watermark_param", default="updated_since")
    ap.add_argument("--page_param", default="page")
    ap.add_argument("--per_page_param", default="per_page")
    ap.add_argument("--per_page", type=int, default=200)
    ap.add_argument("--data_path", default="data", help="Dot path to items, e.g., data.items")
    ap.add_argument("--next_key", default="", help="Cursor key in response root, e.g., 'next' or 'next_cursor'")
    args = ap.parse_args()

    setup_logging(Path(args.logs))
    session = create_session()

    headers = build_headers(args.token_env, args.api_key_env)

    # Parse query params
    params: Dict[str, Any] = {}
    if args.params:
        for part in args.params.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                params[k] = v

    # Incremental loads: if watermark exists, send it
    wm_file = Path(args.watermark_file)
    watermark = get_watermark(wm_file)
    if watermark:
        params[args.watermark_param] = watermark
        logging.info(f"Using watermark {args.watermark_param}={watermark}")

    # Fetch
    records = fetch_paginated(
        session=session,
        base_url=args.base_url,
        endpoint=args.endpoint,
        params=params,
        headers=headers,
        page_param=args.page_param,
        per_page_param=args.per_page_param,
        per_page=args.per_page,
        data_path=args.data_path.split(".") if args.data_path else ["data"],
        next_key=args.next_key or None
    )

    # Normalize
    df = normalize(records)
    if df.empty:
        logging.warning("No data returned by the API.")
        return

    # Update watermark if we can find a suitable column
    maybe_update_watermark(df, wm_file)

    # Persist
    write_output(df, Path(args.output), fmt=args.format)

if __name__ == "__main__":
    main()
