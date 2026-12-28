#!/usr/bin/env python3
"""Fetch US job listings from the Adzuna API and store them in SQLite.

Set ADZUNA_APP_ID and ADZUNA_APP_KEY in the environment before running:
    python scrape_jobs.py [--state GA] [--query engineer] [--daemon]
"""

from __future__ import annotations

import argparse
import logging
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

import httpx


LOG = logging.getLogger("scrape_jobs")
API_URL = "https://api.adzuna.com/v1/api/jobs/us/search/1"
DATABASE_PATH = Path(__file__).resolve().with_name("jobs.db")
REQUEST_DELAY_SECONDS = 1.1
DAEMON_INTERVAL_SECONDS = 6 * 60 * 60
RESULTS_PER_PAGE = 50
STATE_NAMES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas",
    "CA": "California", "CO": "Colorado", "CT": "Connecticut",
    "DE": "Delaware", "FL": "Florida", "GA": "Georgia", "HI": "Hawaii",
    "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa",
    "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine",
    "MD": "Maryland", "MA": "Massachusetts", "MI": "Michigan",
    "MN": "Minnesota", "MS": "Mississippi", "MO": "Missouri",
    "MT": "Montana", "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire",
    "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York",
    "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio",
    "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
    "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota",
    "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont",
    "VA": "Virginia", "WA": "Washington", "WV": "West Virginia",
    "WI": "Wisconsin", "WY": "Wyoming", "DC": "District of Columbia",
}
STATE_NAMES_BY_NAME = {name.casefold(): name for name in STATE_NAMES.values()}


class RequestPacer:
    """Enforce the minimum delay between API requests in this process."""

    def __init__(self, delay: float = REQUEST_DELAY_SECONDS) -> None:
        self.delay = delay
        self.last_request: float | None = None

    def wait(self) -> None:
        if self.last_request is not None:
            elapsed = time.monotonic() - self.last_request
            if elapsed < self.delay:
                time.sleep(self.delay - elapsed)
        self.last_request = time.monotonic()


def display_value(value: Any) -> str:
    """Convert Adzuna's string or display-name values into database text."""
    if value is None:
        return ""
    if isinstance(value, dict):
        value = value.get("display_name", value.get("name", value))
    if isinstance(value, (dict, list)):
        return str(value)
    return str(value).strip()


def get_credentials() -> tuple[str, str]:
    app_id = os.getenv("ADZUNA_APP_ID", "").strip()
    app_key = os.getenv("ADZUNA_APP_KEY", "").strip()
    if not app_id or not app_key:
        raise RuntimeError(
            "Set both ADZUNA_APP_ID and ADZUNA_APP_KEY environment variables."
        )
    return app_id, app_key


def fetch_jobs(
    state: str, query: str, app_id: str, app_key: str, pacer: RequestPacer
) -> list[dict[str, Any]]:
    """Fetch the first page (up to 50 results) for a state."""
    pacer.wait()
    params = {
        "app_id": app_id,
        "app_key": app_key,
        "what": query,
        "where": state,
        "results_per_page": RESULTS_PER_PAGE,
        "content-type": "application/json",
    }

    response = httpx.get(API_URL, params=params, timeout=30.0)
    response.raise_for_status()
    payload = response.json()
    results = payload.get("results", []) if isinstance(payload, dict) else []
    if not isinstance(results, list):
        raise ValueError("Adzuna response field 'results' was not a list")
    return [job for job in results if isinstance(job, dict)]


def initialize_database(database_path: Path = DATABASE_PATH) -> None:
    """Create a dedicated table, leaving any existing jobs table untouched."""
    with sqlite3.connect(database_path) as connection:
        connection.execute(
            """CREATE TABLE IF NOT EXISTS adzuna_jobs (
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL DEFAULT '',
                company TEXT NOT NULL DEFAULT '',
                salary_min REAL,
                salary_max REAL,
                location TEXT NOT NULL DEFAULT '',
                description TEXT NOT NULL DEFAULT '',
                posted TEXT NOT NULL DEFAULT '',
                remote TEXT NOT NULL DEFAULT '',
                url TEXT NOT NULL DEFAULT '',
                state TEXT NOT NULL DEFAULT '',
                fetched_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )"""
        )
        connection.commit()


def as_number(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def save_jobs(jobs: list[dict[str, Any]], state: str, database_path: Path = DATABASE_PATH) -> int:
    """Insert or update postings and return the number of postings saved."""
    initialize_database(database_path)
    saved = 0
    with sqlite3.connect(database_path) as connection:
        for job in jobs:
            job_id = display_value(job.get("id"))
            if not job_id:
                LOG.warning("Skipping an Adzuna result without an id")
                continue

            remote = job.get("remote")
            if isinstance(remote, bool):
                remote = "true" if remote else "false"
            else:
                remote = display_value(remote)

            connection.execute(
                """INSERT INTO adzuna_jobs (
                    id, title, company, salary_min, salary_max, location,
                    description, posted, remote, url, state, fetched_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(id) DO UPDATE SET
                    title=excluded.title,
                    company=excluded.company,
                    salary_min=excluded.salary_min,
                    salary_max=excluded.salary_max,
                    location=excluded.location,
                    description=excluded.description,
                    posted=excluded.posted,
                    remote=excluded.remote,
                    url=excluded.url,
                    state=excluded.state,
                    fetched_at=CURRENT_TIMESTAMP""",
                (
                    job_id,
                    display_value(job.get("title")),
                    display_value(job.get("company")),
                    as_number(job.get("salary_min")),
                    as_number(job.get("salary_max")),
                    display_value(job.get("location")),
                    display_value(job.get("description")),
                    display_value(job.get("posted")),
                    str(remote),
                    display_value(job.get("url")),
                    state,
                ),
            )
            saved += 1
        connection.commit()
    return saved


def scrape_once(state: str, query: str, app_id: str, app_key: str, pacer: RequestPacer) -> int:
    jobs = fetch_jobs(state, query, app_id, app_key, pacer)
    saved = save_jobs(jobs, state)
    print(f"Saved {saved} jobs to {DATABASE_PATH}", flush=True)
    return saved


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Fetch job listings from the Adzuna API.")
    parser.add_argument("--state", default="GA", help="US state abbreviation or name (default: GA).")
    parser.add_argument("--query", default="engineer", help="Job keyword to search for (default: engineer).")
    parser.add_argument(
        "--daemon",
        action="store_true",
        help="Repeat the scrape every six hours until interrupted.",
    )
    args = parser.parse_args()
    state_arg = args.state.strip()
    if not state_arg:
        parser.error("--state cannot be empty")
    if state_arg.upper() in STATE_NAMES:
        args.state = STATE_NAMES[state_arg.upper()]
    else:
        args.state = STATE_NAMES_BY_NAME.get(state_arg.casefold())
        if args.state is None:
            parser.error("--state must be a valid US state abbreviation or full name")
    args.query = args.query.strip()
    if not args.query:
        parser.error("--query cannot be empty")
    return args


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args()
    try:
        app_id, app_key = get_credentials()
    except RuntimeError as exc:
        raise SystemExit(str(exc)) from exc

    pacer = RequestPacer()
    while True:
        started = time.monotonic()
        try:
            scrape_once(args.state, args.query, app_id, app_key, pacer)
        except KeyboardInterrupt:
            LOG.info("Stopped by user")
            break
        except Exception:
            LOG.exception("Adzuna scrape failed")

        if not args.daemon:
            break

        sleep_for = max(0.0, DAEMON_INTERVAL_SECONDS - (time.monotonic() - started))
        LOG.info("Next scrape in %.1f hours", sleep_for / 3600)
        try:
            time.sleep(sleep_for)
        except KeyboardInterrupt:
            LOG.info("Daemon stopped by user")
            break


if __name__ == "__main__":
    main()
