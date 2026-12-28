#!/usr/bin/env python3
"""FastAPI endpoints for querying Adzuna job postings in jobs.db."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware


DATABASE_PATH = Path(__file__).resolve().with_name("jobs.db")
TABLE_NAME = "adzuna_jobs"

app = FastAPI(title="Job Listings API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


def get_connection() -> sqlite3.Connection:
    connection = sqlite3.connect(DATABASE_PATH)
    connection.row_factory = sqlite3.Row
    return connection


def table_columns(connection: sqlite3.Connection) -> set[str]:
    rows = connection.execute(f"PRAGMA table_info({TABLE_NAME})").fetchall()
    return {row["name"] for row in rows}


def table_exists(connection: sqlite3.Connection) -> bool:
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (TABLE_NAME,),
    ).fetchone()
    return row is not None


@app.get("/jobs")
def get_jobs(
    state: str = "Georgia",
    query: str = "engineer",
    salary_min: int | None = None,
    remote: bool | None = None,
    seniority: str | None = Query(default=None, pattern="^(junior|mid|senior|lead)$"),
    limit: int = Query(default=20, ge=1, le=100),
) -> list[dict[str, Any]]:
    """Return jobs matching the supplied filters."""
    with get_connection() as connection:
        if not table_exists(connection):
            return []

        columns = table_columns(connection)
        selected_columns = [
            name
            for name in (
                "id", "title", "company", "salary_min", "salary_max", "location",
                "description", "posted", "remote", "url", "state", "fetched_at",
                "seniority", "skills", "competition", "summary",
            )
            if name in columns
        ]
        if not selected_columns:
            return []

        conditions: list[str] = []
        params: list[Any] = []

        if state.strip() and "state" in columns:
            conditions.append("lower(trim(state)) = lower(trim(?))")
            params.append(state.strip())

        if query.strip():
            searchable = [name for name in ("title", "company", "description") if name in columns]
            if searchable:
                conditions.append(
                    "(" + " OR ".join(f"lower(coalesce({name}, '')) LIKE lower(?)" for name in searchable) + ")"
                )
                pattern = f"%{query.strip()}%"
                params.extend([pattern] * len(searchable))

        if salary_min is not None:
            if "salary_min" not in columns:
                return []
            conditions.append("salary_min >= ?")
            params.append(salary_min)

        if remote is not None:
            if "remote" not in columns:
                return []
            if remote:
                conditions.append("lower(trim(coalesce(remote, ''))) IN ('true', '1', 'yes', 'remote')")
            else:
                conditions.append("lower(trim(coalesce(remote, ''))) IN ('false', '0', 'no', 'onsite', 'on-site')")

        if seniority is not None:
            if "seniority" not in columns:
                return []
            conditions.append("lower(trim(seniority)) = ?")
            params.append(seniority.lower())

        sql = f"SELECT {', '.join(selected_columns)} FROM {TABLE_NAME}"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        sql += " ORDER BY posted DESC LIMIT ?"
        params.append(limit)

        rows = connection.execute(sql, params).fetchall()
        return [dict(row) for row in rows]


@app.get("/health")
def health() -> dict[str, str | int]:
    """Report database job and enriched-job counts."""
    with get_connection() as connection:
        if not table_exists(connection):
            return {"status": "ok", "total_jobs": 0, "enriched": 0}

        columns = table_columns(connection)
        total_jobs = connection.execute(f"SELECT COUNT(*) FROM {TABLE_NAME}").fetchone()[0]
        if "seniority" in columns:
            enriched = connection.execute(
                f"SELECT COUNT(*) FROM {TABLE_NAME} WHERE seniority IS NOT NULL"
            ).fetchone()[0]
        else:
            enriched = 0
        return {"status": "ok", "total_jobs": total_jobs, "enriched": enriched}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("api:app", host="0.0.0.0", port=8000)
