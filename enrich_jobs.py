#!/usr/bin/env python3
"""Enrich unclassified job postings using a local Ollama model."""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
import time
from pathlib import Path
from typing import Any

import httpx


LOG = logging.getLogger("enrich_jobs")
DATABASE_PATH = Path(__file__).resolve().with_name("jobs.db")
OLLAMA_URL = "http://localhost:11434/api/generate"
OLLAMA_MODEL = "llama3.1:8b"
OLLAMA_DELAY_SECONDS = 2.0

# The database may contain postings from either the original scraper or the
# Adzuna scraper. Both tables share the core posting fields used in the prompt.
JOB_TABLES = ("jobs", "adzuna_jobs")
ENRICHMENT_COLUMNS = {
    "seniority": "TEXT",
    "skills": "TEXT",
    "remote": "TEXT",
    "competition": "TEXT",
    "summary": "TEXT",
}
VALID_SENIORITY = {"junior", "mid", "senior", "lead"}
VALID_COMPETITION = {"low", "medium", "high"}


def ensure_enrichment_columns(connection: sqlite3.Connection, table: str) -> None:
    """Add enrichment columns if this database's scraper schema lacks them."""
    columns = {
        row[1] for row in connection.execute(f"PRAGMA table_info({table})").fetchall()
    }
    for column, sql_type in ENRICHMENT_COLUMNS.items():
        if column not in columns:
            connection.execute(f"ALTER TABLE {table} ADD COLUMN {column} {sql_type}")


def available_tables(connection: sqlite3.Connection) -> list[str]:
    existing = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
    }
    return [table for table in JOB_TABLES if table in existing]


def get_pending_jobs(
    connection: sqlite3.Connection, tables: list[str], batch_size: int
) -> tuple[list[tuple[str, sqlite3.Row]], int]:
    """Return up to batch_size un-enriched rows, plus total pending count."""
    total = 0
    for table in tables:
        total += connection.execute(
            f"SELECT COUNT(*) FROM {table} WHERE seniority IS NULL"
        ).fetchone()[0]

    pending: list[tuple[str, sqlite3.Row]] = []
    remaining = batch_size
    for table in tables:
        if remaining <= 0:
            break
        rows = connection.execute(
            f"""SELECT rowid AS _rowid, title, company, location, description
                FROM {table}
                WHERE seniority IS NULL
                ORDER BY rowid
                LIMIT ?""",
            (remaining,),
        ).fetchall()
        pending.extend((table, row) for row in rows)
        remaining -= len(rows)
    return pending, total


def make_prompt(row: sqlite3.Row) -> str:
    return (
        'Given this job posting, respond with ONLY valid JSON, no other text: '
        '{"seniority": "junior"|"mid"|"senior"|"lead", '
        '"skills": [max 10 strings], "remote": true|false, '
        '"competition": "low"|"medium"|"high", '
        '"summary": "one sentence description"}\n\n'
        f"Job title: {row['title'] or ''}\n"
        f"Company: {row['company'] or ''}\n"
        f"Location: {row['location'] or ''}\n"
        f"Description: {row['description'] or ''}"
    )


def validate_result(value: Any) -> dict[str, Any]:
    """Validate and normalize the model's JSON before writing it to SQLite."""
    if not isinstance(value, dict):
        raise ValueError("response must be a JSON object")

    seniority = value.get("seniority")
    if not isinstance(seniority, str) or seniority.lower() not in VALID_SENIORITY:
        raise ValueError("seniority must be junior, mid, senior, or lead")

    skills = value.get("skills")
    if not isinstance(skills, list) or not all(isinstance(item, str) for item in skills):
        raise ValueError("skills must be a list of strings")

    remote = value.get("remote")
    if not isinstance(remote, bool):
        raise ValueError("remote must be a boolean")

    competition = value.get("competition")
    if not isinstance(competition, str) or competition.lower() not in VALID_COMPETITION:
        raise ValueError("competition must be low, medium, or high")

    summary = value.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        raise ValueError("summary must be a non-empty string")

    return {
        "seniority": seniority.lower(),
        "skills": skills[:10],
        "remote": "true" if remote else "false",
        "competition": competition.lower(),
        "summary": summary.strip(),
    }


def ollama_enrich(row: sqlite3.Row, client: httpx.Client) -> dict[str, Any]:
    response = client.post(
        OLLAMA_URL,
        json={
            "model": OLLAMA_MODEL,
            "prompt": make_prompt(row),
            "stream": False,
        },
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("response"), str):
        raise ValueError("Ollama response did not contain a text 'response' field")

    # Intentionally parse strictly: malformed or extra-text responses are
    # skipped rather than guessed at or partially written.
    parsed = json.loads(payload["response"])
    return validate_result(parsed)


def enrich_batch(batch_size: int) -> tuple[int, int]:
    with sqlite3.connect(DATABASE_PATH) as connection:
        connection.row_factory = sqlite3.Row
        tables = available_tables(connection)
        if not tables:
            LOG.warning("No supported job tables found in %s", DATABASE_PATH)
            return 0, 0

        for table in tables:
            ensure_enrichment_columns(connection, table)
        connection.commit()

        pending, total_pending = get_pending_jobs(connection, tables, batch_size)
        if not pending:
            print("Enriched 0/0", flush=True)
            return 0, total_pending

        enriched = 0
        with httpx.Client(timeout=180.0) as client:
            for index, (table, row) in enumerate(pending):
                if index:
                    time.sleep(OLLAMA_DELAY_SECONDS)
                job_label = row["_rowid"]
                try:
                    result = ollama_enrich(row, client)
                except (json.JSONDecodeError, ValueError) as exc:
                    LOG.warning("Skipping %s row %s: invalid Ollama JSON: %s", table, job_label, exc)
                except httpx.HTTPError as exc:
                    LOG.warning("Skipping %s row %s: Ollama request failed: %s", table, job_label, exc)
                else:
                    connection.execute(
                        f"""UPDATE {table}
                            SET seniority = ?, skills = ?, remote = ?,
                                competition = ?, summary = ?
                            WHERE rowid = ? AND seniority IS NULL""",
                        (
                            result["seniority"],
                            json.dumps(result["skills"], ensure_ascii=False),
                            result["remote"],
                            result["competition"],
                            result["summary"],
                            job_label,
                        ),
                    )
                    connection.commit()
                    enriched += 1

                print(f"Enriched {enriched}/{total_pending}", flush=True)

    return enriched, total_pending


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Enrich job postings using local Ollama.")
    parser.add_argument("--batch", type=int, default=20, help="Maximum jobs to process (default: 20).")
    args = parser.parse_args()
    if args.batch < 1:
        parser.error("--batch must be at least 1")
    return args


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args()
    enriched, total = enrich_batch(args.batch)
    LOG.info("Enriched %d of %d pending jobs", enriched, total)


if __name__ == "__main__":
    main()
