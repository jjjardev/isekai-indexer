#!/usr/bin/env python3
"""
isekai_indexer.py — offline, single-file, zero-dependency isekai anime index.

One Python file. No pip packages. One SQLite database. All isekai anime from
AniList's Isekai tag, with the complete upstream Media object preserved.

Subcommands:
    init      create the schema (idempotent)
    sync      fetch all pages slowly, resume from the last checkpoint
    search    full-text + filtered search
    stats     honest index statistics
    reindex   rebuild the full-text index
    serve     localhost HTTP server with an embedded single-page client
    selftest  offline end-to-end check on a temporary database

Example:
    python3 isekai_indexer.py sync --db isekai.db
    python3 isekai_indexer.py search "isekai" --sort popularity --limit 20
    python3 isekai_indexer.py serve --db isekai.db --port 8080
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import random
import re
import sqlite3
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import error as urlerror
from urllib import parse as urlparse
from urllib import request as urlrequest

API_URL = "https://graphql.anilist.co"
DEFAULT_DB = "isekai.db"
TAG = "Isekai"
PAGE_SIZE = 50
MIN_INTERVAL = 3.5          # ~17 requests/minute: well under the 30/min degraded cap
INTERVAL_JITTER = 0.6       # avoid a mechanically perfect cadence (burst limiter)
MAX_RETRIES = 5
SCHEMA_VERSION = 1
THEMES = (
    "newsprint", "sepia", "night", "coal",
    "oxblood", "indigo", "moss", "blueprint",
)
USER_AGENT = "isekai-indexer/1.0 (educational; rate-limited; contact: local user)"

MEDIA_QUERY = """
query ($page: Int, $perPage: Int) {
  Page(page: $page, perPage: $perPage) {
    pageInfo { hasNextPage currentPage perPage }
    media(type: ANIME, tag_in: ["Isekai"], sort: ID) {
      id idMal type format status season seasonYear seasonInt
      episodes duration countryOfOrigin isLicensed source hashtag
      averageScore meanScore popularity favourites trending isAdult
      siteUrl updatedAt bannerImage
      title { romaji english native userPreferred }
      synonyms
      description(asHtml: false)
      startDate { year month day }
      endDate { year month day }
      coverImage { extraLarge large medium color }
      trailer { id site thumbnail }
      genres
      tags { name description rank isGeneralSpoiler isMediaSpoiler isAdult }
      rankings { rank type context year }
      externalLinks { url site type language color icon }
      streamingEpisodes { title thumbnail url site }
      studios(isMain: true) { edges { isMain node { id name siteUrl } } }
      characters(perPage: 5, sort: [ROLE, RELEVANCE]) {
        edges { role node { id name { full native } } }
      }
      staff(perPage: 5, sort: [RELEVANCE]) {
        edges { role node { id name { full native } } }
      }
    }
  }
}
"""

COLUMNS = [
    "id", "id_mal", "title_romaji", "title_english", "title_native", "title_preferred",
    "synonyms", "description", "type", "format", "status", "season", "season_year",
    "season_int", "episodes", "duration", "country", "is_licensed", "source", "hashtag",
    "average_score", "mean_score", "popularity", "favourites", "trending", "is_adult",
    "start_date", "end_date", "site_url", "cover_image", "banner_image", "isekai_tag_rank",
    "genres", "tags", "rankings", "external_links", "streaming_episodes", "studios",
    "characters", "staff", "raw_json", "content_hash", "fetched_at", "source_updated_at",
]

LIST_FIELDS = {
    "synonyms": "synonyms",
    "genres": "genres",
    "tags": "tags",
    "rankings": "rankings",
    "external_links": "externalLinks",
    "streaming_episodes": "streamingEpisodes",
}

SEARCH_COLUMNS = [
    "id", "title_romaji", "title_english", "title_native", "title_preferred",
    "format", "status", "season_year", "episodes", "average_score", "mean_score",
    "popularity", "favourites", "isekai_tag_rank", "site_url", "cover_image",
    "start_date",
]

DETAIL_COLUMNS = [
    "id", "id_mal", "title_preferred", "title_romaji", "title_english",
    "title_native", "format", "status", "start_date", "episodes",
    "isekai_tag_rank", "average_score", "popularity", "description",
    "site_url", "cover_image",
]


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _obj(value):
    return value if isinstance(value, dict) else {}


def _list(value):
    return value if isinstance(value, list) else []


def _date(value) -> str | None:
    d = _obj(value)
    year = d.get("year")
    if year is None:
        return None
    month, day = d.get("month"), d.get("day")
    if month is None and day is None:
        return f"{int(year):04d}"
    return f"{int(year):04d}-{(month or 1):02d}-{(day or 1):02d}"


def normalize(media: dict) -> dict:
    """Flatten one AniList Media object into the normalized row dictionary."""
    title = _obj(media.get("title"))
    cover = _obj(media.get("coverImage"))
    trailer = _obj(media.get("trailer"))
    start = media.get("startDate")
    end = media.get("endDate")

    raw = json.dumps(media, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()

    tags = _list(media.get("tags"))
    rank = next(
        (t.get("rank") for t in tags if isinstance(t, dict) and t.get("name") == TAG),
        None,
    )

    character_edges = _list(_obj(media.get("characters")).get("edges"))
    staff_edges = _list(_obj(media.get("staff")).get("edges"))
    studio_edges = _list(_obj(media.get("studios")).get("edges"))

    out = {
        "id": media.get("id"),
        "id_mal": media.get("idMal"),
        "title_romaji": title.get("romaji"),
        "title_english": title.get("english"),
        "title_native": title.get("native"),
        "title_preferred": title.get("userPreferred") or title.get("romaji"),
        "description": media.get("description"),
        "type": media.get("type"),
        "format": media.get("format"),
        "status": media.get("status"),
        "season": media.get("season"),
        "season_year": media.get("seasonYear"),
        "season_int": media.get("seasonInt"),
        "episodes": media.get("episodes"),
        "duration": media.get("duration"),
        "country": media.get("countryOfOrigin"),
        "is_licensed": int(bool(media.get("isLicensed"))),
        "source": media.get("source"),
        "hashtag": media.get("hashtag"),
        "average_score": media.get("averageScore"),
        "mean_score": media.get("meanScore"),
        "popularity": media.get("popularity"),
        "favourites": media.get("favourites"),
        "trending": media.get("trending"),
        "is_adult": int(bool(media.get("isAdult"))),
        "start_date": _date(start),
        "end_date": _date(end),
        "site_url": media.get("siteUrl"),
        "cover_image": cover.get("large") or cover.get("extraLarge") or cover.get("medium"),
        "banner_image": media.get("bannerImage"),
        "isekai_tag_rank": rank,
        "trailer": trailer,
        "studios": json.dumps(studio_edges, ensure_ascii=False),
        "characters": json.dumps(character_edges, ensure_ascii=False),
        "staff": json.dumps(staff_edges, ensure_ascii=False),
        "raw_json": raw,
        "content_hash": digest,
        "fetched_at": now_iso(),
        "source_updated_at": media.get("updatedAt"),
    }
    for column, upstream in LIST_FIELDS.items():
        out[column] = json.dumps(_list(media.get(upstream)), ensure_ascii=False)
    # Trailer is preserved inside raw_json; no dedicated column needed.
    out.pop("trailer", None)
    return {column: out.get(column) for column in COLUMNS}


# --------------------------------------------------------------------------- #
# Storage layer (single-file pattern: one SQLite file, WAL, idempotent writes)
# --------------------------------------------------------------------------- #

def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=30, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA cache_size=-8000")
    return conn


def fts_mode(conn: sqlite3.Connection) -> str:
    row = conn.execute("SELECT value FROM meta WHERE key='fts'").fetchone()
    return row["value"] if row else "none"


def init_db(db_path: str, verbose: bool = True) -> tuple[sqlite3.Connection, bool]:
    conn = connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL")
    columns_sql = ",\n".join(
        "id INTEGER PRIMARY KEY" if c == "id" else f"{c} {'INTEGER' if c in ('id_mal','season_year','season_int','episodes','duration','is_licensed','average_score','mean_score','popularity','favourites','trending','is_adult','isekai_tag_rank','source_updated_at') else 'TEXT'}"
        for c in COLUMNS
        if c != "id"
    )
    conn.execute(f"CREATE TABLE IF NOT EXISTS anime (\n  id INTEGER PRIMARY KEY,\n{columns_sql}\n)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_anime_rank ON anime(isekai_tag_rank)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_anime_pop ON anime(popularity)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_anime_year ON anime(season_year)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_anime_start_date ON anime(start_date)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_anime_hash ON anime(content_hash)")

    mode = "like"
    try:
        conn.execute(
            "CREATE VIRTUAL TABLE IF NOT EXISTS anime_fts USING fts5("
            "title, description, genres, synonyms)"
        )
        mode = "fts5"
    except sqlite3.OperationalError:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS anime_fts ("
            "rowid INTEGER PRIMARY KEY, title TEXT, description TEXT, "
            "genres TEXT, synonyms TEXT)"
        )
    conn.execute("CREATE TABLE IF NOT EXISTS sync_state (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("CREATE TABLE IF NOT EXISTS user_state (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES ('schema', ?)",
        (str(SCHEMA_VERSION),),
    )
    conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('fts', ?)", (mode,))
    conn.commit()
    if verbose:
        print(f"db={db_path} schema={SCHEMA_VERSION} fts={mode}")
    return conn, mode == "fts5"


def get_state(conn: sqlite3.Connection, key: str, default=None):
    row = conn.execute("SELECT value FROM sync_state WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def set_state(conn: sqlite3.Connection, key: str, value) -> None:
    conn.execute(
        "INSERT INTO sync_state(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )


def fts_delete(conn: sqlite3.Connection, media_id: int) -> None:
    conn.execute("DELETE FROM anime_fts WHERE rowid=?", (media_id,))


def fts_insert(conn: sqlite3.Connection, row: dict) -> None:
    title = row["title_preferred"] or row["title_romaji"] or row["title_english"] or ""
    conn.execute(
        "INSERT INTO anime_fts(rowid, title, description, genres, synonyms) "
        "VALUES (?, ?, ?, ?, ?)",
        (
            row["id"],
            title or "",
            row["description"] or "",
            row["genres"] or "",
            row["synonyms"] or "",
        ),
    )


_COLS = ",".join(COLUMNS)
_PH = ",".join("?" for _ in COLUMNS)
_UPD = ",".join(f"{c}=excluded.{c}" for c in COLUMNS if c != "id")
_UPSERT_SQL = f"INSERT INTO anime ({_COLS}) VALUES ({_PH}) ON CONFLICT(id) DO UPDATE SET {_UPD}"


def upsert(conn: sqlite3.Connection, media: dict, has_fts: bool, tally: dict,
           known_hashes: dict | None = None) -> bool:
    """Insert or update one anime. Returns True when a row was actually written."""
    if media.get("id") is None:
        tally["skipped"] += 1
        return False
    row = normalize(media)
    old = known_hashes.get(row["id"]) if known_hashes is not None else None
    if old is None:
        found = conn.execute(
            "SELECT content_hash FROM anime WHERE id=?", (row["id"],)
        ).fetchone()
        old = found["content_hash"] if found else None
    if old == row["content_hash"]:
        tally["unchanged"] += 1
        return False

    conn.execute(_UPSERT_SQL, [row[c] for c in COLUMNS])
    if known_hashes is not None:
        known_hashes[row["id"]] = row["content_hash"]
    if has_fts:
        fts_delete(conn, row["id"])
        fts_insert(conn, row)
    tally["written"] += 1
    return True


# --------------------------------------------------------------------------- #
# Upstream client (slow, respectful, resumable)
# --------------------------------------------------------------------------- #

_last_call = 0.0
_rate_lock = threading.Lock()
_sync_lock = threading.Lock()
_sync_status = {
    "running": False, "status": "idle", "page": 0, "pages": 0,
    "written": 0, "unchanged": 0, "last_run_seen": 0, "note": "",
    "started": None, "finished": None, "error": None,
}


def _throttle(interval: float = MIN_INTERVAL) -> None:
    global _last_call
    with _rate_lock:
        target = max(3.0, interval) + random.uniform(0, INTERVAL_JITTER)
        wait = target - (time.monotonic() - _last_call)
        if wait <= 0:
            _last_call = time.monotonic()
            return
    time.sleep(wait)
    with _rate_lock:
        _last_call = time.monotonic()


def fetch_page(page: int, per_page: int, timeout: float, interval: float = MIN_INTERVAL) -> dict:
    """POST one GraphQL page. Honors rate-limit headers and retries gently."""
    body = json.dumps({"query": MEDIA_QUERY, "variables": {"page": page, "perPage": per_page}})
    last_error = "unknown error"
    for attempt in range(MAX_RETRIES + 1):
        _throttle(interval)
        req = urlrequest.Request(
            API_URL,
            data=body.encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": USER_AGENT,
            },
            method="POST",
        )
        try:
            with urlrequest.urlopen(req, timeout=timeout) as response:
                payload = json.loads(response.read().decode("utf-8"))
                if not isinstance(payload, dict):
                    raise RuntimeError("malformed upstream response")
                remaining = response.headers.get("X-RateLimit-Remaining")
                try:
                    remaining_count = int(remaining) if remaining is not None else None
                except ValueError:
                    remaining_count = None
                if remaining_count is not None and remaining_count <= 2:
                    reset = response.headers.get("X-RateLimit-Reset")
                    delay = 30.0
                    if reset:
                        try:
                            delay = max(3.0, float(reset) - time.time() + 1)
                        except ValueError:
                            pass
                    delay = min(delay, 120.0)
                    print(f"rate budget low ({remaining_count} left); resting {delay:.0f}s",
                          file=sys.stderr)
                    time.sleep(delay)
                    _last_call = time.monotonic()
                if payload.get("errors"):
                    message = payload["errors"][0].get("message", "GraphQL error")
                    raise RuntimeError(f"AniList GraphQL error: {message}")
                data = payload.get("data")
                page = data.get("Page") if isinstance(data, dict) else None
                if not isinstance(page, dict):
                    raise RuntimeError("malformed upstream response: no Page object")
                return page
        except urlerror.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            last_error = f"HTTP {exc.code}: {raw[:200]}"
            if exc.code == 429:
                retry_after = exc.headers.get("Retry-After", "30")
                try:
                    delay = float(retry_after)
                except (TypeError, ValueError):
                    try:
                        delay = max(2.0, parsedate_to_datetime(retry_after).timestamp() - time.time())
                    except (TypeError, ValueError, OverflowError):
                        delay = 30.0
                print(f"429 from AniList; waiting {delay:.0f}s", file=sys.stderr)
                time.sleep(min(delay, 120.0))
                continue
            if exc.code < 500:
                raise RuntimeError(last_error) from exc
        except urlerror.URLError as exc:
            last_error = f"network error: {exc.reason}"
        except (ValueError, KeyError, RuntimeError) as exc:
            raise RuntimeError(f"bad upstream response: {exc}") from exc
        if attempt < MAX_RETRIES:
            delay = min(3.0 * (2 ** attempt), 60.0)
            print(f"retry {attempt + 1}/{MAX_RETRIES} in {delay:.0f}s: {last_error}",
                  file=sys.stderr)
            time.sleep(delay)
    raise RuntimeError(f"all retries exhausted: {last_error}")


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #

def cmd_init(args) -> int:
    init_db(args.db, verbose=True)
    print(f"initialized {args.db}")
    return 0


def perform_sync(
    db_path: str,
    max_pages: int | None = None,
    per_page: int = PAGE_SIZE,
    timeout: float = 90.0,
    restart: bool = False,
    progress=None,
    interval: float = MIN_INTERVAL,
) -> dict:
    """One checkpointed sync. `progress(info)` is called on start and per page."""
    if max_pages is not None and max_pages < 1:
        raise ValueError("--max-pages must be >= 1")
    conn, has_fts = init_db(db_path, verbose=False)
    per_page = max(1, min(50, per_page))
    completed = get_state(conn, "completed", "0") == "1"
    failed = get_state(conn, "sync_failed", "0") == "1"
    last_page = int(get_state(conn, "last_page", "0"))
    if restart:
        start_page, mode = 1, "restart"
    elif failed and last_page > 0:
        # A failed run resumes at its checkpoint, never repeats from page 1 (D27).
        start_page, mode = last_page + 1, "resume after failure"
    elif max_pages is not None and last_page > 0:
        # Trickle sessions advance the cursor so new tail entries are reached (D18).
        start_page, mode = last_page + 1, "trickle"
    elif completed:
        # An unrestricted healthy sync refreshes from page 1; hashes skip unchanged rows.
        start_page, mode = 1, "full refresh"
    else:
        start_page, mode = last_page + 1, "resume"
    tally = {"written": 0, "unchanged": 0, "skipped": 0}
    pages_done = 0
    total_seen = 0
    empty_streak = 0
    page = start_page
    started = now_iso()

    def report(done: bool, note: str = "") -> None:
        if progress is None:
            return
        progress({
            "running": not done,
            "page": page,
            "pages": pages_done,
            "written": tally["written"],
            "unchanged": tally["unchanged"],
            "last_run_seen": total_seen,
            "done": done,
            "note": note,
            "started": started,
            "finished": now_iso() if done else None,
        })

    report(False, f"start: page={page} per_page={per_page} mode={mode} "
                  f"max_pages={max_pages or 'all'} interval={max(3.0, interval):.1f}s")
    try:
        while True:
            payload = fetch_page(page, per_page, timeout, interval)
            medias = _list(payload.get("media"))
            ids = [m.get("id") for m in medias if m.get("id") is not None]
            known = {}
            if ids:
                placeholders = ",".join("?" for _ in ids)
                known = {r["id"]: r["content_hash"] for r in conn.execute(
                    f"SELECT id, content_hash FROM anime WHERE id IN ({placeholders})", ids
                )}
            for media in medias:
                upsert(conn, media, has_fts, tally, known)
            conn.commit()

            pages_done += 1
            total_seen += len(medias)
            empty_streak = empty_streak + 1 if not medias else 0
            if empty_streak >= 2:
                raise RuntimeError("two consecutive empty pages with hasNextPage; aborting")
            conn.executemany(
                "INSERT INTO sync_state(key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                [("last_page", str(page)), ("last_run_seen", str(total_seen)),
                 ("last_sync", now_iso())],
            )
            report(False, f"page {page}: +{len(medias)} | "
                          f"written={tally['written']} unchanged={tally['unchanged']}")
            conn.commit()

            if not payload.get("pageInfo", {}).get("hasNextPage"):
                set_state(conn, "completed", "1")
                set_state(conn, "last_page", "0")  # wrap for the next trickle cycle (D18)
                set_state(conn, "sync_failed", "0")
                set_state(conn, "last_error", "")
                conn.commit()
                report(True, "upstream exhausted; sync complete")
                break
            if max_pages is not None and pages_done >= max_pages:
                report(True, f"trickle limit reached ({pages_done} pages); checkpoint saved")
                break
            page += 1
    except Exception as exc:
        # Keep the checkpoint; mark failure so the next run resumes, not restarts (D27).
        try:
            set_state(conn, "sync_failed", "1")
            set_state(conn, "last_error", str(exc))
            conn.commit()
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()
    return {
        "pages": pages_done,
        "written": tally["written"],
        "unchanged": tally["unchanged"],
        "skipped": tally["skipped"],
        "seen": total_seen,
        "finished": now_iso(),
    }


def sync_status_snapshot() -> dict:
    with _sync_lock:
        return dict(_sync_status)


def web_sync_worker(db_path: str, max_pages: int | None) -> None:
    """Background worker for the web sync control (D17)."""
    def progress(info: dict) -> None:
        with _sync_lock:
            _sync_status.update({
                "running": info["running"], "status": "running",
                "page": info["page"], "pages": info["pages"],
                "written": info["written"], "unchanged": info["unchanged"],
                "last_run_seen": info["last_run_seen"], "note": info["note"],
                "started": info["started"], "finished": info["finished"],
            })
    waits = (0, 30, 60)
    last_error = "unknown error"
    for attempt, wait in enumerate(waits):
        if wait:
            with _sync_lock:
                _sync_status.update({
                    "running": True, "status": "running",
                    "note": f"Retrying in {wait}s (attempt {attempt + 1}/3)",
                    "error": last_error,
                })
            time.sleep(wait)
        try:
            result = perform_sync(db_path, max_pages=max_pages, progress=progress)
            with _sync_lock:
                _sync_status.update({
                    "running": False, "status": "done", "note": "index refreshed",
                    "finished": result["finished"], "error": None,
                })
            return
        except Exception as exc:
            last_error = str(exc)
    # All attempts exhausted: leave the button enabled so a manual press resumes.
    with _sync_lock:
        _sync_status.update({
            "running": False, "status": "error",
            "note": "Sync failed — press SYNC INDEX to resume from the checkpoint",
            "error": last_error, "finished": now_iso(),
        })


def cmd_sync(args) -> int:
    if args.max_pages is not None and args.max_pages < 1:
        print("--max-pages must be >= 1", file=sys.stderr)
        return 2

    def progress(info: dict) -> None:
        if info.get("note"):
            print(info["note"], flush=True)

    try:
        summary = perform_sync(
            args.db, args.max_pages, args.per_page, args.timeout, args.restart,
            progress, args.interval,
        )
    except KeyboardInterrupt:
        print("\ninterrupted; checkpoint preserved", file=sys.stderr)
        return 130
    except (RuntimeError, ValueError) as exc:
        print(f"sync stopped: {exc}; checkpoint preserved", file=sys.stderr)
        return 2
    print(f"done: pages={summary['pages']} written={summary['written']} "
          f"unchanged={summary['unchanged']} skipped={summary['skipped']}")
    return 0


def _fts_match(query: str) -> str | None:
    tokens = [t for t in re.findall(r"\w+", query, re.UNICODE) if t][:12]
    if not tokens:
        return None
    return " AND ".join('"' + t.replace('"', '""') + '"*' for t in tokens)


def search_rows(
    conn: sqlite3.Connection,
    has_fts: bool,
    query: str = "",
    min_rank: int | None = None,
    min_score: int | None = None,
    fmt: str | None = None,
    year: int | None = None,
    limit: int = 20,
    sort: str = "relevance",
    full: bool = False,
    offset: int = 0,
    hide_watched: bool = False,
    watched_only: bool = False,
) -> list[dict]:
    where: list[str] = []
    params: list = []
    select = "a.*" if full else ",".join(f"a.{c}" for c in SEARCH_COLUMNS)
    order = "a.popularity DESC"
    join = "FROM anime a"
    fts_match = None

    if query:
        if has_fts:
            fts_match = _fts_match(query)
            if fts_match:
                join = "FROM anime_fts f JOIN anime a ON a.id=f.rowid"
                where.append("anime_fts MATCH ?")
                params.append(fts_match)
                if sort == "relevance":
                    # bm25() works with the f alias; keep the selected columns intact.
                    select = f"{select}, bm25(anime_fts) AS rel"
                    order = "rel ASC"
        if not fts_match:
            escaped = query.replace("\\", "\\\\").replace("%", r"\%").replace("_", r"\_")
            like = "%" + escaped + "%"
            where.append(
                "(a.title_romaji LIKE ? ESCAPE '\\' OR a.title_english LIKE ? ESCAPE '\\' "
                "OR a.title_native LIKE ? ESCAPE '\\' OR a.description LIKE ? ESCAPE '\\' "
                "OR a.genres LIKE ? ESCAPE '\\' OR a.synonyms LIKE ? ESCAPE '\\')"
            )
            params.extend([like] * 6)
    if min_rank is not None:
        where.append("a.isekai_tag_rank >= ?")
        params.append(min_rank)
    if min_score is not None:
        where.append("a.average_score >= ?")
        params.append(min_score)
    if hide_watched or watched_only:
        try:
            watched = [
                int(r[0].split(":", 1)[1])
                for r in conn.execute("SELECT key FROM user_state WHERE key LIKE 'bookmark:%'")
                if r[0].split(":", 1)[1].isdigit()
            ]
        except sqlite3.OperationalError:
            watched = []
        placeholders = ",".join("?" for _ in watched) if watched else ""
        if watched_only:
            if watched:
                where.append(f"a.id IN ({placeholders})")
                params.extend(watched)
            else:
                where.append("0=1")
        elif watched and hide_watched:
            where.append(f"a.id NOT IN ({placeholders})")
            params.extend(watched)
    if fmt:
        where.append("a.format = ?")
        params.append(fmt)
    if year is not None:
        where.append("(a.season_year = ? OR (a.start_date >= ? AND a.start_date < ?))")
        params.extend([year, f"{year}-01-01", f"{year+1}-01-01"])

    if sort == "popularity":
        order = "a.popularity DESC"
    elif sort == "score":
        order = "a.average_score DESC"
    elif sort == "favourites":
        order = "a.favourites DESC"
    elif sort in ("recent", "newest"):
        order = "a.start_date DESC"
    elif sort == "id":
        order = "a.id ASC"

    sql = f"SELECT {select} {join}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += f" ORDER BY {order} LIMIT ? OFFSET ?"
    params.append(max(1, min(200, limit)))
    params.append(max(0, offset))
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if fts_match and ("fts5" in message or "match" in message or "no such column" in message):
            # Only genuine FTS problems fall back; other SQL bugs must surface.
            return search_rows(conn, False, query, min_rank, min_score, fmt, year,
                               limit, sort, full, offset, hide_watched, watched_only)
        raise


def cmd_search(args) -> int:
    if not os.path.exists(args.db):
        print(f"no database at {args.db}; run init/sync first", file=sys.stderr)
        return 2
    conn = connect(args.db)
    rows = search_rows(
        conn, fts_mode(conn) == "fts5", args.query, args.min_rank, args.min_score,
        args.format, args.year, args.limit, args.sort, args.json_full, args.offset,
        args.unwatched, args.watched_only,
    )
    conn.close()
    if args.json or args.json_full:
        print(json.dumps(rows, ensure_ascii=False, indent=2))
        return 0
    if not rows:
        print("no matches")
        return 0
    print(f"{'ID':>9}  {'SCORE':>5}  {'RANK':>4}  {'EPS':>4}  {'YEAR':>4}  TITLE")
    for row in rows:
        title = row.get("title_preferred") or row.get("title_romaji") or row.get("title_english") or "?"
        print(
            f"{row.get('id', 0):>9}  {(row.get('average_score') or 0):>5}  "
            f"{(row.get('isekai_tag_rank') or 0):>4}  {(row.get('episodes') or 0):>4}  "
            f"{(row.get('season_year') or 0):>4}  {title}"
        )
    return 0


def get_stats(db_path: str) -> dict:
    conn = connect(db_path)
    count = conn.execute("SELECT count(*) FROM anime").fetchone()[0]
    max_id = conn.execute("SELECT max(id) FROM anime").fetchone()[0] or 0
    last = get_state(conn, "last_sync")
    completed = get_state(conn, "completed", "0")
    seen = get_state(conn, "last_run_seen", "0")
    mode = fts_mode(conn)
    watched_ids = get_user_state(db_path)["bookmarks"]
    watched_count = 0
    if watched_ids:
        placeholders = ",".join("?" for _ in watched_ids)
        watched_count = conn.execute(
            f"SELECT count(*) FROM anime WHERE id IN ({placeholders})", watched_ids
        ).fetchone()[0]
    conn.close()
    size = sum(
        os.path.getsize(path)
        for path in (db_path, db_path + "-wal", db_path + "-shm")
        if os.path.exists(path)
    )
    return {
        "count": count,
        "max_id": max_id,
        "last_run_seen": int(seen),
        "last_sync": last,
        "completed": completed == "1",
        "fts": mode,
        "db_bytes": size,
        "watched_count": watched_count,
        "watched_percent": round(10000 * watched_count / count) / 100 if count else 0,
    }


def get_user_state(db_path: str) -> dict:
    """Theme + bookmarks, persisted in the same SQLite file (D15)."""
    conn = connect(db_path)
    try:
        row = conn.execute("SELECT value FROM user_state WHERE key='theme'").fetchone()
        theme = row["value"] if row and row["value"] in THEMES else THEMES[0]
        bookmarks = [
            int(r["key"].split(":", 1)[1])
            for r in conn.execute("SELECT key FROM user_state WHERE key LIKE 'bookmark:%'")
            if r["key"].split(":", 1)[1].isdigit()
        ]
    except sqlite3.OperationalError:
        # Older DBs without the UI table simply have default state.
        theme, bookmarks = THEMES[0], []
    finally:
        conn.close()
    return {"theme": theme, "bookmarks": sorted(bookmarks)}


def set_user_state(db_path: str, payload: dict) -> dict:
    conn = connect(db_path)
    conn.execute("CREATE TABLE IF NOT EXISTS user_state (key TEXT PRIMARY KEY, value TEXT)")
    if payload.get("theme") in THEMES:
        conn.execute(
            "INSERT INTO user_state(key, value) VALUES ('theme', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (payload["theme"],),
        )
    for key, action in (("bookmark_add", "add"), ("bookmark_remove", "remove")):
        value = payload.get(key)
        if isinstance(value, int) or (isinstance(value, str) and value.isdigit()):
            media_id = int(value)
            if action == "add":
                conn.execute(
                    "INSERT OR REPLACE INTO user_state(key, value) VALUES (?, '1')",
                    (f"bookmark:{media_id}",),
                )
            else:
                conn.execute("DELETE FROM user_state WHERE key=?", (f"bookmark:{media_id}",))
    conn.commit()
    conn.close()
    return get_user_state(db_path)


def bookmark_rows(db_path: str) -> list[dict]:
    ids = get_user_state(db_path)["bookmarks"]
    if not ids:
        return []
    placeholders = ",".join("?" for _ in ids)
    conn = connect(db_path)
    rows = conn.execute(
        f"SELECT id, title_preferred, title_romaji, title_english, cover_image, "
        f"isekai_tag_rank, average_score FROM anime WHERE id IN ({placeholders}) "
        f"ORDER BY id",
        ids,
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def cmd_stats(args) -> int:
    if not os.path.exists(args.db):
        print(f"no database at {args.db}", file=sys.stderr)
        return 2
    stats = get_stats(args.db)
    if args.json:
        print(json.dumps(stats, indent=2))
    else:
        print(f"worlds:      {stats['count']}")
        print(f"entered:     {stats['watched_count']} ({stats['watched_percent']}%)")
        print(f"seen this sync: {stats['last_run_seen']}")
        print(f"max id:      {stats['max_id']}")
        print(f"last sync:   {stats['last_sync'] or 'never'}")
        print(f"completed:   {stats['completed']}")
        print(f"fts:         {stats['fts']}")
        print(f"db bytes:    {stats['db_bytes']}")
    return 0


def cmd_reindex(args) -> int:
    conn, has_fts = init_db(args.db, verbose=False)
    conn.execute("DELETE FROM anime_fts")
    total = conn.execute(
        "INSERT INTO anime_fts(rowid, title, description, genres, synonyms) "
        "SELECT id, COALESCE(title_preferred, title_romaji, title_english, ''), "
        "COALESCE(description, ''), COALESCE(genres, ''), COALESCE(synonyms, '') FROM anime"
    ).rowcount
    conn.commit()
    conn.close()
    print(f"reindexed {total} rows (fts={'fts5' if has_fts else 'like'})")
    return 0


# --------------------------------------------------------------------------- #
# Embedded web client + HTTP server
# --------------------------------------------------------------------------- #

INDEX_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Isekai Index — A Catalogue of Another Worlds</title>
<style>
:root{--paper:#f3f0e8;--ink:#1b1a18;--sub:#6d685e;--line:#cec8bb;--plate:#e7e2d7;--accent:#8b2f24;--gold:#8a6300;--serif:Georgia,'Iowan Old Style','Times New Roman',serif;--sans:ui-sans-serif,system-ui,-apple-system,'Segoe UI',sans-serif}
body[data-theme='sepia']{--paper:#efe4cd;--ink:#2e2519;--sub:#6b5a40;--line:#d2c3a5;--plate:#e4d6b8;--accent:#9c4a1f;--gold:#7a5600}
body[data-theme='night']{--paper:#17181a;--ink:#e6e2d8;--sub:#9a968c;--line:#3a3b3d;--plate:#222426;--accent:#d9785e;--gold:#d9b24c}
body[data-theme='coal']{--paper:#0c0c0c;--ink:#f2f0eb;--sub:#a8a49b;--line:#303030;--plate:#171717;--accent:#e0b64a;--gold:#e0b64a}
body[data-theme='oxblood']{--paper:#f4ede8;--ink:#241a1a;--sub:#7c6663;--line:#d8c6bf;--plate:#e9dbd5;--accent:#8e2431;--gold:#8a6300}
body[data-theme='indigo']{--paper:#eceef3;--ink:#17203a;--sub:#4b5674;--line:#c3c9d8;--plate:#dde1eb;--accent:#2f4b8f;--gold:#8a6300}
body[data-theme='moss']{--paper:#eef0e7;--ink:#1d2a1f;--sub:#4c584a;--line:#c7d0bd;--plate:#dde3d4;--accent:#3f6b43;--gold:#8a6300}
body[data-theme='blueprint']{--paper:#dce6f2;--ink:#16304d;--sub:#425d78;--line:#a9bfd6;--plate:#c9d8e8;--accent:#1f5c8b;--gold:#8a6300}
*{box-sizing:border-box}
html{background:var(--paper)}
body{margin:0;background:var(--paper);color:var(--ink);font:14px/1.5 var(--sans);-webkit-font-smoothing:antialiased}
button,input,select{font:inherit;color:inherit}
a{color:inherit;text-decoration:none;border-bottom:1px solid var(--line)}
a:hover{border-color:var(--accent);color:var(--accent)}
.masthead{padding:26px 30px 20px;border-bottom:1px solid var(--ink)}
.mast-top{display:flex;justify-content:space-between;gap:16px;align-items:baseline;flex-wrap:wrap}
.kicker,.tiny{font-size:10px;letter-spacing:.18em;text-transform:uppercase;color:var(--sub)}
#actionStatus{min-height:15px}
h1{font:400 clamp(34px,6.5vw,66px)/.92 var(--serif);letter-spacing:-.035em;margin:8px 0 0}
h1 em{font-style:italic;color:var(--accent)}
.dek{font:15px/1.55 var(--serif);color:var(--sub);max-width:62ch;margin:12px 0 0}
.syndex{text-align:right;display:grid;gap:6px;min-width:150px}
.syndex #stamp{font:12px/1.4 var(--serif);letter-spacing:.04em;text-transform:none;color:var(--ink);font-variant-numeric:tabular-nums}
.syncbtn{border:1px solid var(--ink);background:transparent;padding:7px 12px;font-size:10px;letter-spacing:.16em;text-transform:uppercase;cursor:pointer}
.syncbtn:hover{background:var(--ink);color:var(--paper)}
.syncbtn:disabled{opacity:.5;cursor:wait}
.themebar{display:flex;gap:8px;flex-wrap:wrap;margin-top:14px}
.themebar button{border:0;border-bottom:1px solid transparent;background:transparent;padding:6px 2px;font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:var(--sub);cursor:pointer}
.themebar button:hover{color:var(--ink);border-bottom-color:var(--line)}
.themebar button[aria-pressed='true']{background:transparent;color:var(--ink);border-bottom-color:var(--ink)}
.toolbar{display:grid;grid-template-columns:minmax(200px,2fr) repeat(5,minmax(84px,1fr)) minmax(190px,1.5fr);border-bottom:1px solid var(--ink)}
.seg{display:flex;border:0;border-bottom:1px solid var(--line);height:26px;align-items:flex-end}
.seg button{flex:1;min-width:0;white-space:nowrap;border:0;background:transparent;color:var(--sub);height:24px;padding:0 5px;font-size:9px;letter-spacing:.08em;text-transform:uppercase;cursor:pointer}
.seg button.on{color:var(--ink);box-shadow:inset 0 -2px 0 var(--ink)}
.cell{padding:9px 12px;border-right:1px solid var(--line);min-width:0}
.cell:last-child{border-right:0}
.cell>label,.cell>.lbl{display:block;font-size:9px;line-height:1.4;letter-spacing:.16em;text-transform:uppercase;color:var(--sub);margin:0 0 4px}
.cell input,.cell select{width:100%;height:26px;border:0;border-bottom:1px solid var(--line);background:transparent;padding:0 0 2px;font:15px/1.4 var(--serif)}
.cell input:focus,.cell select:focus{outline:2px solid var(--accent);outline-offset:1px;border-color:var(--accent)}
.themebar button:focus-visible,.syncbtn:focus-visible,.star:focus-visible,.dclose:focus-visible,.openrec:focus-visible,.saved li:focus-visible,#sentinel:focus-visible,#clearFilters:focus-visible,#qclear:focus-visible{outline:2px solid var(--accent);outline-offset:2px}
.layout{display:grid;grid-template-columns:minmax(0,1fr) 232px}
.browse{padding:22px 30px 70px;min-width:0}
.count-line{display:flex;justify-content:space-between;font:11px/1.4 var(--sans);letter-spacing:.14em;text-transform:uppercase;color:var(--sub);margin-bottom:12px}
.count-line #shown{font-family:var(--serif);font-size:13px;letter-spacing:.02em;text-transform:none}
#grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(176px,1fr));border-top:1px solid var(--line);border-left:1px solid var(--line)}
.entry{position:relative;padding:13px;border-right:1px solid var(--line);border-bottom:1px solid var(--line);cursor:pointer;min-width:0}
.entry:hover,.entry:focus-within{background:var(--plate);box-shadow:inset 0 0 0 1px var(--accent)}
.plate{aspect-ratio:2/3;border:1px solid var(--line);background:var(--plate);display:grid;place-items:center;overflow:hidden}
.plate img{display:block;width:100%;height:100%;object-fit:cover;filter:saturate(.7) contrast(1.05)}
.plate .glyph{font:44px/1 var(--serif);color:var(--sub)}
.no{font-size:10px;letter-spacing:.12em;color:var(--sub);margin-top:9px}
.name{display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;min-height:2.5em;font:16px/1.25 var(--serif);margin-top:3px;overflow-wrap:break-word;hyphens:auto}
.meta{font-size:11px;color:var(--sub);margin-top:5px}
.star{position:absolute;top:9px;right:9px;width:34px;height:34px;background:var(--paper);border:1px solid var(--line);color:var(--sub);cursor:pointer;line-height:32px;text-align:center;font-size:20px}
.star.on{color:var(--gold);background:var(--paper);border-color:var(--gold)}
.star:hover{color:var(--gold);border-color:var(--gold)}
#sentinel{display:block;width:100%;padding:26px;text-align:center;font:inherit;font-size:10px;letter-spacing:.2em;text-transform:uppercase;color:var(--sub);background:transparent;border:0;cursor:pointer}
#sentinel:disabled{cursor:default;opacity:1}
#sentinel[data-state="empty"]{font:italic 17px/1.5 var(--serif);letter-spacing:normal;text-transform:none;color:var(--sub);padding:48px 18px}
#sentinel[data-state="error"]{font:11px/1.4 var(--sans);letter-spacing:.14em;text-transform:uppercase;color:var(--accent);padding:20px}
#sentinel[data-state="loading"]{font:10px/1.4 var(--sans);letter-spacing:.2em;text-transform:uppercase;color:var(--sub)}
#sentinel[data-state="end"]{font:italic 14px/1.5 var(--serif);letter-spacing:normal;text-transform:none;color:var(--sub)}
.visually-hidden{position:absolute;width:1px;height:1px;margin:-1px;padding:0;overflow:hidden;clip:rect(0 0 0 0);white-space:nowrap;border:0}
.openrec{display:block;width:100%;text-align:left;border:0;background:transparent;padding:0;cursor:pointer;color:inherit;font:inherit}
.qwrap{position:relative}.qwrap input{padding-right:24px}.qwrap button{position:absolute;right:0;top:2px;border:0;background:transparent;cursor:pointer;color:var(--sub)}
#clearFilters{border:0;background:transparent;padding:0;color:var(--accent);cursor:pointer;font:inherit;font-size:10px;letter-spacing:.16em;text-transform:uppercase}
.detail-head{display:flex;align-items:flex-start;justify-content:space-between;gap:12px;margin-top:12px}
.detail-head .star{position:static;top:auto;right:auto;width:auto;height:auto;line-height:1;padding:8px 10px;margin:0;font-size:15px}
body:has(.detail.open)::before{content:"";position:fixed;inset:0;background:rgba(0,0,0,.28);z-index:19;pointer-events:none}
.detail::before{content:"Record";display:block;font-size:10px;letter-spacing:.18em;text-transform:uppercase;color:var(--sub);border-bottom:1px solid var(--line);padding:0 0 10px 0;margin-bottom:4px}
#dbody>.no{margin-top:10px}
.sidebar{border-left:1px solid var(--line);padding:22px 16px;min-height:100vh}
.sidebar h2{font:400 19px var(--serif);margin:0 0 4px}
.threshold{height:1px;background:var(--line);position:relative;margin:12px 0 14px}
.threshold i{position:absolute;left:0;top:-2px;height:5px;width:0;background:var(--accent);transition:width .25s ease}
.saved{list-style:none;padding:0;margin:14px 0 0}
.saved li{position:relative;display:grid;grid-template-columns:34px minmax(0,1fr);gap:8px;padding:8px 32px 8px 0;border-bottom:1px solid var(--line);font:12px/1.3 var(--serif);cursor:pointer}
.saved .star{top:3px;right:0;width:38px;height:38px;line-height:36px;font-size:18px}
.saved li{padding:10px 42px 10px 0}
.saved li:hover{color:var(--accent)}
.saved li:hover .n{color:var(--sub)}
.saved li.empty{cursor:default;display:block;border-bottom:0}
.saved .n{font:9px var(--sans);font-variant-numeric:tabular-nums;color:var(--sub);letter-spacing:.04em}
.detail{position:fixed;inset:0 0 0 auto;width:min(560px,100%);background:var(--paper);border-left:1px solid var(--ink);transform:translateX(101%);transition:transform .2s ease;overflow:auto;z-index:20;padding:26px 30px 60px}
.detail.open{transform:none}
.dclose{position:static;float:none;flex:0 0 auto;border:1px solid var(--line);background:transparent;width:36px;height:36px;cursor:pointer;color:var(--sub);font-size:18px;line-height:34px}
#dbody > .plate{width:180px;margin-top:12px}
.detail h2{font:400 32px/1.08 var(--serif);letter-spacing:-.02em;margin:16px 0 4px}
.dl{border-top:1px solid var(--line);margin-top:18px}
.dl div{display:grid;grid-template-columns:130px 1fr;gap:10px;padding:7px 0;border-bottom:1px solid var(--line);font-size:12px}
.dl dt{font-size:9px;letter-spacing:.14em;text-transform:uppercase;color:var(--sub);padding-top:2px}
.dl dd{margin:0;font:13px/1.4 var(--serif);font-variant-numeric:tabular-nums}
.desc{font:15px/1.65 var(--serif);margin-top:20px;white-space:pre-wrap}
#dbody>a.tiny{display:inline-block;margin-top:18px}
.empty{font:13px var(--serif);color:var(--sub)}
@media(max-width:900px){.layout{display:flex;flex-direction:column}.sidebar{order:-1;border-left:0;border-top:0;border-bottom:1px solid var(--ink);min-height:auto;padding:10px 18px;display:grid;grid-template-columns:auto minmax(60px,1fr) auto;align-items:center;column-gap:12px}.sidebar h2{grid-column:1;grid-row:1;margin:0}.sidebar #watchedcount{grid-column:3;grid-row:1;white-space:nowrap}.sidebar .kicker{display:none}.sidebar .threshold{grid-column:2;grid-row:1;margin:0}.saved{display:none}.toolbar{grid-template-columns:repeat(2,minmax(0,1fr))}.cell:first-child{grid-column:1/-1}.cell:last-child .seg{max-width:320px}.masthead,.browse,.detail{padding-left:18px;padding-right:18px}}
@media(max-width:600px){.masthead{padding:20px 18px 16px}.mast-top{display:block}h1{font-size:clamp(34px,10vw,44px);white-space:nowrap}.dek{max-width:none}.syndex{margin-top:16px;min-width:0;text-align:left;display:grid;grid-template-columns:auto minmax(0,1fr);column-gap:14px;row-gap:2px;align-items:center}.syndex .syncbtn{grid-row:1 / span 2}.themebar{flex-wrap:nowrap;overflow-x:auto;padding-bottom:4px;scrollbar-width:thin}.themebar::-webkit-scrollbar{height:3px}.themebar::-webkit-scrollbar-thumb{background:var(--line)}.themebar button{flex:0 0 auto}.saved .star{width:44px;height:44px;line-height:42px}}
</style></head><body data-theme="__THEME__"><div id="srStatus" class="visually-hidden" role="status" aria-live="polite" aria-atomic="true"></div>
<header class="masthead">
 <div class="mast-top">
  <div><div class="kicker">A catalogue of another worlds · Vol. I</div>
   <h1>Isekai <em>Index</em></h1>
   <p class="dek">An offline register of anime that cross the boundary into another world. Every entry carries its full record; the index is yours to keep.</p></div>
  <div class="syndex"><button class="syncbtn" id="syncbtn">SYNC INDEX</button>
   <div class="tiny" id="syncmsg">—</div><div class="tiny" id="stamp">—</div></div>
 </div>
 <div class="themebar" id="themes"></div>
</header>
<div class="toolbar">
 <div class="cell"><label for="q">Search the index</label><div class="qwrap"><input id="q" placeholder="title, synopsis, genre…" autocomplete="off"><button id="qclear" type="button" aria-label="Clear search" hidden>×</button></div></div>
 <div class="cell"><label for="sort">Order</label><select id="sort"><option value="popularity" selected>popularity</option><option value="relevance">relevance</option><option value="score">score</option><option value="favourites">favourites</option><option value="newest">newest</option><option value="id">accession</option></select></div>
 <div class="cell"><label for="format">Format</label><select id="format"><option value="">all</option><option>TV</option><option>MOVIE</option><option>ONA</option><option>OVA</option><option>SPECIAL</option></select></div>
 <div class="cell"><label for="year">Year</label><input id="year" type="number" min="1900" max="2100" placeholder="—"></div>
 <div class="cell"><label for="min_rank">Isekai rank</label><input id="min_rank" type="number" min="0" max="100" placeholder="—"></div>
 <div class="cell"><label for="min_score">Score ≥</label><input id="min_score" type="number" min="0" max="100" placeholder="—"></div>
 <div class="cell"><span class="lbl" id="viewlbl">View</span><div class="seg" id="viewFilter" role="radiogroup" aria-labelledby="viewlbl"><button type="button" data-view="unentered" class="on" role="radio" aria-checked="true" tabindex="0">Unentered</button><button type="button" data-view="entered" role="radio" aria-checked="false" tabindex="-1">Entered</button><button type="button" data-view="all" role="radio" aria-checked="false" tabindex="-1">All</button></div></div>
</div>
<div class="layout">
 <main class="browse">
  <div id="actionStatus" class="tiny"></div>
   <div class="count-line"><span id="shown">—</span><span id="endnote"></span><button id="clearFilters" type="button" hidden>clear filters</button></div>
  <div id="grid"></div>
  <button id="sentinel" type="button">More worlds below</button>
 </main>
 <aside class="sidebar"><h2>Worlds Entered</h2><div class="kicker">Across the threshold</div>
  <div class="tiny" id="watchedcount">0 of 0 worlds</div>
  <div class="threshold"><i id="thresholdfill"></i></div>
  <ul class="saved" id="saved" tabindex="-1"></ul></aside>
</div>
<section class="detail" id="detail" role="dialog" aria-modal="true" aria-label="World record" aria-hidden="true" tabindex="-1" inert><div class="tiny" id="dstate"></div><div id="dbody"></div></section>
<script>
(function(){
const $=id=>document.getElementById(id);
const TOKEN = __TOKEN__;
function api(path,opts){opts=opts||{};const headers=Object.assign({},opts.headers||{});if(TOKEN)headers.Authorization='Bearer '+TOKEN;opts.headers=headers;return window.fetch(path,opts);}
const THEMES=['newsprint','sepia','night','coal','oxblood','indigo','moss','blueprint'];
let bookmarks=new Set(), offset=0, busy=false, done=false, gen=0, ctrl=null, view='unentered';
let loadError=false, lastFocus=null, focusStarId=null, syncFails=0, syncPrev='idle', savedGen=0, retryTimer=null;
function announce(msg){$('srStatus').textContent=msg;}
function clearRetryTimer(){if(retryTimer){clearInterval(retryTimer);retryTimer=null;}}
function setSentinel(text,state){
  const s=$('sentinel');s.textContent=text;
  if(state)s.dataset.state=state;else delete s.dataset.state;
}
function safeUrl(u){try{const x=new URL(u,location.href);return (x.protocol==='http:'||x.protocol==='https:')?x.href:'';}catch(e){return '';}}
function plainText(v){return String(v||'').replace(/<br\s*\/?>/gi,'\n').replace(/<\/(p|div|li|h[1-6])>/gi,'\n').replace(/<[^>]+>/g,'').replace(/&nbsp;/g,' ').replace(/&amp;/g,'&').replace(/&lt;/g,'<').replace(/&gt;/g,'>').replace(/&quot;/g,'"').replace(/&#39;/g,"'").replace(/\n{3,}/g,'\n\n').trim();}
function el(tag,cls,text){const n=document.createElement(tag);if(cls)n.className=cls;if(text!==undefined)n.textContent=text;return n;}
function glyph(a){return (a.title_preferred||a.title_romaji||'?').trim().charAt(0).toUpperCase();}
function plate(a){
  const p=el('div','plate'); const u=safeUrl(a.cover_image||'');
  if(u){const im=document.createElement('img');im.loading='lazy';im.alt='';im.src=u;
    im.onerror=()=>{p.replaceChildren(el('span','glyph',glyph(a)));};p.append(im);}
  else p.append(el('span','glyph',glyph(a)));
  return p;
}
function syncStar(id,on){
  document.querySelectorAll('.star[data-star-id="'+id+'"]').forEach(s=>{
    s.textContent=on?'★':'☆';s.classList.toggle('on',on);
    s.setAttribute('aria-pressed',String(on));
    const label=on?'Remove from entered':'Mark as entered';
    s.setAttribute('aria-label',label);s.title=label;
  });
}
function optimisticProgress(delta){
  const wc=$('watchedcount'),m=/^(\d+) of (\d+) worlds$/.exec(wc.textContent);
  const count=m?+m[2]:0,cur=m?+m[1]:0,next=Math.max(0,cur+delta);
  const pct=count?Math.round(10000*next/count)/100:0;
  wc.textContent=next+' of '+count+' worlds';
  const fill=$('thresholdfill');fill.style.width=pct+'%';fill.style.minWidth=next?'2px':'0';
  $('stamp').textContent=count+' worlds · '+next+' entered · '+pct+'%';
}
function optimisticSaved(a,add){
  const ul=$('saved'),existing=ul.querySelector('li[data-id="'+a.id+'"]');
  const empty=ul.querySelector('li.empty');if(empty)empty.remove();
  if(add&&!existing){
    const li=el('li');li.dataset.id=String(a.id);li.tabIndex=0;li.setAttribute('role','group');
    li.setAttribute('aria-label','Entered world: '+(a.title_preferred||a.title_romaji||'#'+a.id));
    li.append(el('span','n',String(a.id)),el('span','',a.title_preferred||a.title_romaji||'#'+a.id),makeStar(a,null));
    li.onclick=()=>openDetail(a.id);
    li.addEventListener('keydown',e=>{if((e.key==='Enter'||e.key===' ')&&e.target===li){e.preventDefault();openDetail(a.id);}});
    ul.append(li);
  }else if(!add&&existing)existing.remove();
  if(!ul.children.length)ul.append(el('li','empty','No worlds entered yet.'));
}
function afterToggle(a,add,source){
  const leavesView=(add&&view==='unentered')||(!add&&view==='entered');
  if(leavesView){
    const card=(source&&source.closest('.entry'))||$('grid').querySelector('.entry[data-id="'+a.id+'"]');
    if(card){
      const hadFocus=card.contains(document.activeElement);
      const fallback=card.nextElementSibling&&card.nextElementSibling.querySelector('.star')
        ||card.previousElementSibling&&card.previousElementSibling.querySelector('.star')
        ||(!$('sentinel').disabled?$('sentinel'):($('clearFilters').hidden?$('q'):$('clearFilters')));
      card.remove();
      if(hadFocus&&fallback)fallback.focus({preventScroll:true});
    }
    offset=Math.max(0,offset-1);
    $('shown').textContent=$('grid').querySelectorAll('.entry').length+' entries shown';
  }else if(!add&&view==='unentered'){
    const y=scrollY;load(true).then(()=>scrollTo(0,y));
  }else $('shown').textContent=$('grid').querySelectorAll('.entry').length+' entries shown';
}
function makeStar(a,onToggle){
  const b=el('button','star'+(bookmarks.has(a.id)?' on':''),bookmarks.has(a.id)?'★':'☆');
  b.type='button';b.dataset.starId=String(a.id);
  const label=()=>bookmarks.has(a.id)?'Remove from entered':'Mark as entered';
  b.title=label();b.setAttribute('aria-label',b.title);b.setAttribute('aria-pressed',String(bookmarks.has(a.id)));
  b.onclick=async e=>{
    e.stopPropagation();if(b.disabled)return;
    const add=!bookmarks.has(a.id),fromSaved=!!b.closest('.saved');
    const card=b.closest('.entry'),idx=card?[...card.parentNode.children].indexOf(card):-1;
    b.disabled=true;if(fromSaved)focusStarId=a.id;
    bookmarks[add?'add':'delete'](a.id);syncStar(a.id,add);
    optimisticProgress(add?1:-1);optimisticSaved(a,add);
    const immediate=!!(card&&onToggle&&leavesViewFor(add));
    if(immediate)onToggle(add,b);
    try{
      const r=await api('/api/state',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify(add?{bookmark_add:a.id}:{bookmark_remove:a.id})});
      if(!r.ok)throw new Error('save failed');
      if(onToggle&&!immediate)onToggle(add,b);
      renderSaved();updateProgress(add?'Marked as entered':'Removed from entered');
    }catch(err){
      bookmarks[add?'delete':'add'](a.id);syncStar(a.id,!add);
      optimisticProgress(add?-1:1);optimisticSaved(a,!add);
      if(immediate&&idx>=0&&!card.isConnected){
        const grid=$('grid');grid.insertBefore(card,grid.children[idx]||null);
        offset=Math.max(0,offset+1);
        $('shown').textContent=grid.querySelectorAll('.entry').length+' entries shown';
      }
      if(fromSaved)renderSaved();
      announce('Could not update entered state — try again.');
    }finally{b.disabled=false;}
  };
  return b;
}
function leavesViewFor(add){return (add&&view==='unentered')||(!add&&view==='entered');}
function star(a){return makeStar(a,(add,b)=>afterToggle(a,add,b));}
function card(a){
  const c=el('article','entry');c.dataset.id=String(a.id);c.append(plate(a));
  const title=a.title_preferred||a.title_romaji||a.title_english||'untitled';
  const open=el('button','openrec');open.type='button';
  open.setAttribute('aria-label','Open record: '+title);
  open.append(el('div','no','№ '+String(a.id).padStart(6,'0')),
              el('div','name',title),
              el('div','meta',[a.format,a.season_year,a.average_score?'score '+a.average_score:null,a.episodes?a.episodes+' eps':null].filter(Boolean).join(' · ')));
  open.onclick=()=>openDetail(a.id);
  c.append(open,star(a));
  return c;
}
function params(){const p=new URLSearchParams();p.set('q',$('q').value);p.set('sort',$('sort').value);
  for(const id of ['format','year','min_rank','min_score'])if($(id).value)p.set(id,$(id).value);
  if(view!=='all')p.set('view',view);
  p.set('limit','24');p.set('offset',String(offset));return p;}
async function load(reset){
  if(reset){gen++;if(ctrl)ctrl.abort();offset=0;done=false;busy=false;loadError=false;
    $('grid').replaceChildren();$('shown').textContent='Searching…';
    $('endnote').textContent='';$('clearFilters').hidden=true;
    $('sentinel').disabled=false;delete $('sentinel').dataset.state;}
  if(busy||done||loadError)return;
  const mine=gen;ctrl=new AbortController();busy=true;
  setSentinel('Loading the index','loading');
  try{
    const r=await api('/api/search?'+params(),{signal:ctrl.signal});
    if(!r.ok)throw new Error('HTTP '+r.status);
    const rows=await r.json();
    if(!Array.isArray(rows))throw new Error('bad response');
    if(mine!==gen)return;
    const frag=document.createDocumentFragment();
    for(const a of rows)frag.append(card(a));
    $('grid').append(frag);
    offset+=rows.length;
    const filtered=!!($('q').value||$('format').value||$('year').value||$('min_rank').value||$('min_score').value||view!=='unentered');
    $('clearFilters').hidden=!filtered;
    $('shown').textContent=offset+' entries shown';$('endnote').textContent='';
    if(!rows.length&&offset===0){
      done=true;
      let total=0;try{const s=await api('/api/stats').then(x=>x.json());total=s.count||0;}catch(e){}
      if(mine!==gen)return;
      let msg;
      if(total===0)msg='No worlds indexed yet — press SYNC INDEX to begin.';
      else if(view==='entered')msg=filtered?'No entered worlds match these filters.':'No entered worlds yet — star a world to track it.';
      else if(view==='all')msg=filtered?'No worlds match these filters.':'No worlds indexed yet.';
      else msg=filtered?'No unentered worlds match these filters.':'Every world is entered — nothing left to browse.';
      setSentinel(msg,'empty');$('sentinel').disabled=true;announce(msg);
    }else if(rows.length<24){
      done=true;$('endnote').textContent='end of index';
      setSentinel('End of index','end');$('sentinel').disabled=true;
    }else{setSentinel('More worlds below','idle');$('sentinel').disabled=false;}
  }catch(e){
    if(e.name!=='AbortError'&&mine===gen){
      loadError=true;
      setSentinel('Could not load the index — click to retry','error');
      $('sentinel').disabled=false;announce('Could not load the index.');
    }
  }finally{
    if(mine===gen){busy=false;
      if(!done&&!loadError)requestAnimationFrame(()=>{
        if($('sentinel').getBoundingClientRect().top<innerHeight+300)load(false);
      });}
  }
}
function renderSaved(){
  const mine=++savedGen,ul=$('saved');
  api('/api/bookmarks').then(r=>r.json()).then(rows=>{
    if(mine!==savedGen)return;
    ul.replaceChildren();
    if(!rows.length){ul.append(el('li','empty','No worlds entered yet.'));return;}
    for(const a of rows){
      const li=el('li');li.dataset.id=String(a.id);li.tabIndex=0;li.setAttribute('role','group');
      li.setAttribute('aria-label','Entered world: '+(a.title_preferred||a.title_romaji||'#'+a.id));
      li.append(el('span','n',String(a.id)),el('span','',a.title_preferred||a.title_romaji||'#'+a.id),makeStar(a,null));
      li.onclick=()=>openDetail(a.id);
      li.addEventListener('keydown',e=>{if((e.key==='Enter'||e.key===' ')&&e.target===li){e.preventDefault();openDetail(a.id);}});
      ul.append(li);
    }
    if(focusStarId!==null){
      const target=ul.querySelector('li[data-id="'+focusStarId+'"] .star')||ul.querySelector('li .star');
      if(target)target.focus({preventScroll:true});else ul.focus({preventScroll:true});
      focusStarId=null;
    }
  }).catch(()=>{});
}
function makeClose(){const b=el('button','dclose','×');b.type='button';
  b.setAttribute('aria-label','Close record (Esc)');b.onclick=closeDetail;return b;}
async function openDetail(id){
  const d=$('detail');lastFocus=document.activeElement;
  ['masthead','toolbar','layout'].forEach(c=>{const n=document.querySelector('.'+c);if(n)n.inert=true;});
  $('dbody').replaceChildren(el('p','empty','Loading record…'),makeClose());
  $('dstate').textContent='';d.scrollTop=0;
  d.classList.add('open');d.setAttribute('aria-hidden','false');d.inert=false;
  d.focus({preventScroll:true});
  try{
    const r=await api('/api/anime/'+id);if(!r.ok)throw new Error('record unavailable');
    const a=await r.json();const body=$('dbody');body.replaceChildren();
    const head=el('div','detail-head');
    const ds=makeStar(a,(add,b)=>afterToggle(a,add,b));ds.classList.add('dstar');
    head.append(ds,makeClose());body.append(head,plate(a));
    body.append(el('div','no','№ '+String(a.id).padStart(6,'0')));
    body.append(el('h2','',a.title_preferred||a.title_romaji||'untitled'));
    const dl=el('dl','dl');
    const rows=[['native title',a.title_native],['mal id',a.id_mal],['format',a.format],['status',a.status],['aired',a.start_date],['episodes',a.episodes],['isekai rank',a.isekai_tag_rank],['score',a.average_score],['popularity',a.popularity]];
    for(const [k,v] of rows){if(v===null||v===undefined)continue;const row=el('div');row.append(el('dt','',k),el('dd','',String(v)));dl.append(row);}
    body.append(dl);
    body.append(el('div','desc',plainText(a.description)||'(no synopsis recorded)'));
    const u=safeUrl(a.site_url);
    if(u){const link=el('a','tiny','VIEW ON ANILIST');link.href=u;link.target='_blank';link.rel='noopener';body.append(link);}
    const cb=body.querySelector('.dclose');if(cb)cb.focus({preventScroll:true});
  }catch(e){
    $('dbody').replaceChildren(el('p','empty','Record unavailable.'),makeClose());
    const cb=$('dbody').querySelector('.dclose');if(cb)cb.focus({preventScroll:true});
  }
}
function closeDetail(){
  const d=$('detail');if(!d.classList.contains('open'))return;
  d.classList.remove('open');d.setAttribute('aria-hidden','true');d.inert=true;
  ['masthead','toolbar','layout'].forEach(c=>{const n=document.querySelector('.'+c);if(n)n.inert=false;});
  if(lastFocus&&lastFocus.isConnected&&lastFocus.focus)lastFocus.focus({preventScroll:true});
  else{const x=$('grid').querySelector('.star')||$('sentinel');if(x)x.focus({preventScroll:true});}
}
function applyTheme(name){
  if(!THEMES.includes(name))return;
  document.body.dataset.theme=name;
  [...$('themes').children].forEach((b,i)=>b.setAttribute('aria-pressed',String(THEMES[i]===name)));
  api('/api/state',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({theme:name})});
}
THEMES.forEach((t,i)=>{const b=el('button','',String(i+1)+' '+t);b.onclick=()=>applyTheme(t);$('themes').append(b);});
function syncRelevanceOption(){
  const opt=$('sort').querySelector('option[value="relevance"]');
  opt.disabled=!$('q').value.trim();
  if(opt.disabled&&$('sort').value==='relevance')$('sort').value='popularity';
}
let timer;
$('q').addEventListener('input',()=>{$('qclear').hidden=!$('q').value;syncRelevanceOption();clearTimeout(timer);timer=setTimeout(()=>load(true),220);});
$('qclear').onclick=()=>{$('q').value='';$('qclear').hidden=true;syncRelevanceOption();load(true);$('q').focus();};
for(const id of ['sort','format','year','min_rank','min_score'])$(id).addEventListener('change',()=>load(true));
function setView(v){if(v===view)return;view=v;
  [...$('viewFilter').children].forEach(x=>{
    const on=x.dataset.view===v;x.classList.toggle('on',on);
    x.setAttribute('aria-checked',String(on));x.tabIndex=on?0:-1;
  });
  load(true);}
[...$('viewFilter').children].forEach(b=>{b.onclick=()=>setView(b.dataset.view);});
$('viewFilter').addEventListener('keydown',e=>{
  const keys=['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'];if(!keys.includes(e.key))return;
  e.preventDefault();const items=[...$('viewFilter').children],i=items.indexOf(document.activeElement);
  const step=(e.key==='ArrowRight'||e.key==='ArrowDown')?1:-1;
  const next=(i+step+items.length)%items.length;
  setView(items[next].dataset.view);items[next].focus();
});
$('clearFilters').onclick=()=>{
  ['q','format','year','min_rank','min_score'].forEach(id=>$(id).value='');
  $('qclear').hidden=true;syncRelevanceOption();$('sort').value='popularity';
  if(view!=='unentered')setView('unentered');else load(true);
  $('q').focus();
};
$('sentinel').addEventListener('click',()=>{loadError=false;load(false);});
document.addEventListener('click',e=>{
  const d=$('detail');
  if(d.classList.contains('open')&&!d.contains(e.target)&&!e.target.closest('.entry,.saved li,.openrec,.star'))closeDetail();
});
document.addEventListener('keydown',e=>{
  const d=$('detail');
  if(d.classList.contains('open')&&e.key==='Tab'){
    const f=[...d.querySelectorAll('button,a,[tabindex]:not([tabindex="-1"])')].filter(n=>!n.disabled);
    if(f.length){const first=f[0],last=f[f.length-1];
      if(e.shiftKey&&document.activeElement===first){e.preventDefault();last.focus();}
      else if(!e.shiftKey&&document.activeElement===last){e.preventDefault();first.focus();}}
  }
  const t=e.target;
  const editing=t&&(t.tagName==='INPUT'||t.tagName==='SELECT'||t.tagName==='TEXTAREA'||t.isContentEditable);
  if(e.key==='/'&&!editing&&!d.classList.contains('open')){e.preventDefault();$('q').focus();}
  else if(e.key==='Escape'){
    if(d.classList.contains('open'))closeDetail();
    else if($('q').value){$('q').value='';$('qclear').hidden=true;syncRelevanceOption();load(true);$('q').focus();}
  }
  else if(!editing&&!d.classList.contains('open')&&/^[1-8]$/.test(e.key))applyTheme(THEMES[Number(e.key)-1]);
});
if('IntersectionObserver'in window){new IntersectionObserver(es=>{if(es.some(e=>e.isIntersecting)&&!$('sentinel').disabled&&!loadError)load(false);},{rootMargin:'300px'}).observe($('sentinel'));}
function updateProgress(msg){
  return api('/api/stats').then(r=>r.json()).then(s=>{
    $('watchedcount').textContent=s.watched_count+' of '+s.count+' worlds';
    const fill=$('thresholdfill');fill.style.width=(s.watched_percent||0)+'%';
    fill.style.minWidth=s.watched_count>0?'2px':'0';
    $('stamp').textContent=s.count+' worlds · '+s.watched_count+' entered · '+(s.watched_percent||0)+'%';
    if(msg)announce(msg+' — '+s.watched_count+' of '+s.count+' worlds ('+(s.watched_percent||0)+'%)');
  }).catch(()=>{if(msg)announce(msg);});
}
function syncStatus(){
  api('/api/sync/status').then(r=>r.json()).then(s=>{
    syncFails=0;
    const wasRunning=syncPrev==='running';syncPrev=s.status||'idle';
    $('syncbtn').disabled=!!s.running;
    $('syncbtn').setAttribute('aria-busy',String(!!s.running));
    $('syncbtn').textContent=s.running?'SYNCING…':(s.failed?'RESUME INDEX':'SYNC INDEX');
    if(s.running){
      if(s.note&&s.note.indexOf('Retrying')===0){
        const m=/Retrying in (\d+)s/.exec(s.note);
        if(m){const end=Date.now()+Number(m[1])*1000;clearRetryTimer();
          const tick=()=>{const left=Math.max(0,Math.ceil((end-Date.now())/1000));
            if(left>0)$('syncmsg').textContent='Retrying in '+left+'s — checkpoint saved';else clearRetryTimer();};
          tick();retryTimer=setInterval(tick,1000);
        }
      }else{clearRetryTimer();
        $('syncmsg').textContent='page '+(s.page||0)+(s.written?' · +'+s.written+' new':'')+
          (s.unchanged?' · '+s.unchanged+' unchanged':'');}
      setTimeout(syncStatus,1500);
    }else if(s.status==='error'){
      clearRetryTimer();
      const reason=(s.error||s.last_error||'').trim();
      $('syncmsg').textContent='Sync failed — checkpoint preserved. '+
        (reason?reason.slice(0,140)+' — press RESUME INDEX':'Press RESUME INDEX to continue.');
      $('syncmsg').title=reason;
      if(syncPrev!=='error')announce('Sync failed. Checkpoint preserved. '+(reason||'Press RESUME INDEX.'));
    }else if(s.status==='done'){
      clearRetryTimer();
      $('syncmsg').textContent='Index up to date';
      renderSaved();updateProgress();
      if(wasRunning){const y=scrollY;load(true).then(()=>scrollTo(0,y));}
    }else{clearRetryTimer();$('syncmsg').textContent='—';}
  }).catch(()=>{
    $('syncmsg').textContent='Status unavailable — retrying';
    $('syncbtn').disabled=false;
    if(syncFails++<6)setTimeout(syncStatus,Math.min(1500*syncFails,10000));
  });
}
$('syncbtn').onclick=()=>{
  if($('syncbtn').disabled)return;
  $('syncbtn').disabled=true;
  api('/api/sync',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'})
    .then(r=>{
      if(r.status===202){$('syncmsg').textContent='Queued';syncStatus();return;}
      if(r.status===409){$('syncmsg').textContent='A sync is already running';syncStatus();return;}
      return r.json().then(e=>{$('syncmsg').textContent=e.error||'Sync refused';syncStatus();});
    })
    .catch(()=>{$('syncmsg').textContent='Sync unavailable — try again';$('syncbtn').disabled=false;});
};
updateProgress();
syncStatus();
syncRelevanceOption();
api('/api/state').then(r=>r.json()).then(s=>{applyTheme(s.theme);bookmarks=new Set(s.bookmarks);renderSaved();}).finally(()=>load(true));
})();
</script></body></html>
"""


class IndexHandler(BaseHTTPRequestHandler):
    server_version = "IsekaiIndex/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return  # quiet by default; requests are receipted elsewhere

    def _send(self, code: int, body: str | bytes, ctype: str = "application/json; charset=utf-8"):
        data = body.encode("utf-8") if isinstance(body, str) else body
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)

    def _json(self, code: int, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False))

    def _authorized(self) -> bool:
        token = getattr(self.server, "token", None)
        if not token:
            return True
        header = self.headers.get("Authorization", "")
        return hmac.compare_digest(header, f"Bearer {token}")

    def do_GET(self):
        if not self._authorized():
            self._json(401, {"error": "unauthorized"})
            return
        parsed = urlparse.urlsplit(self.path)
        path, qs = parsed.path, urlparse.parse_qs(parsed.query)
        db_path = self.server.db_path

        if path == "/":
            self._send(200, self.server.index_html, "text/html; charset=utf-8")
            return
        if path == "/api/health":
            self._json(200, {"ok": True, "service": "isekai-indexer"})
            return
        if path == "/api/stats":
            self._json(200, get_stats(db_path))
            return
        if path == "/api/state":
            self._json(200, get_user_state(db_path))
            return
        if path == "/api/sync/status":
            status = sync_status_snapshot()
            try:
                snapshot_conn = connect(db_path)
                status["last_error"] = get_state(snapshot_conn, "last_error") or ""
                status["failed"] = get_state(snapshot_conn, "sync_failed", "0") == "1"
                snapshot_conn.close()
            except sqlite3.Error:
                status["last_error"], status["failed"] = "", False
            self._json(200, status)
            return
        if path == "/api/bookmarks":
            self._json(200, bookmark_rows(db_path))
            return
        if path == "/api/search":
            conn = connect(db_path)
            try:
                def number(name, default=None, low=None, high=None):
                    raw = qs.get(name, [None])[0]
                    if raw is None or not str(raw).lstrip("-").isdigit():
                        return default
                    value = int(raw)
                    if low is not None and value < low:
                        value = low
                    if high is not None and value > high:
                        value = high
                    return value
                view = qs.get("view", [""])[0]
                legacy_hide = qs.get("hide_watched", [""])[0] in ("1", "true", "yes")
                rows = search_rows(
                    conn,
                    fts_mode(conn) == "fts5",
                    qs.get("q", [""])[0],
                    number("min_rank"),
                    number("min_score"),
                    qs.get("format", [None])[0] or None,
                    number("year"),
                    number("limit", 30, 1, 200),
                    qs.get("sort", ["relevance"])[0],
                    False,
                    number("offset", 0, 0),
                    view == "unentered" or (not view and legacy_hide),
                    view == "entered" or qs.get("watched_only", [""])[0] in ("1", "true", "yes"),
                )
                self._json(200, rows)
            except (sqlite3.Error, ValueError) as exc:
                self._json(400, {"error": str(exc)})
            finally:
                conn.close()
            return
        if path.startswith("/api/anime/"):
            raw_id = path[len("/api/anime/"):]
            if not raw_id.isdigit():
                self._json(400, {"error": "bad id"})
                return
            conn = connect(db_path)
            row = conn.execute(
                "SELECT " + ",".join(DETAIL_COLUMNS) + " FROM anime WHERE id=?",
                (int(raw_id),),
            ).fetchone()
            conn.close()
            if row is None:
                self._json(404, {"error": "not found"})
            else:
                self._json(200, dict(row))
            return
        self._json(404, {"error": "not found"})

    def do_POST(self):
        if not self._authorized():
            self._json(401, {"error": "unauthorized"})
            return
        parsed = urlparse.urlsplit(self.path)
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except (TypeError, ValueError):
            self._json(400, {"error": "bad Content-Length"})
            return
        if length < 0 or length > 65536:
            self._json(413, {"error": "body too large"})
            return
        ctype = self.headers.get("Content-Type", "").split(";", 1)[0].strip()
        origin = self.headers.get("Origin")
        if ctype != "application/json" or (
            origin and urlparse.urlsplit(origin).netloc != self.headers.get("Host", "")
        ):
            self._json(403, {"error": "forbidden"})
            return
        try:
            raw = self.rfile.read(length) if length else b"{}"
            payload = json.loads(raw.decode("utf-8")) if raw else {}
            if not isinstance(payload, dict):
                raise ValueError("body must be a JSON object")
        except (ValueError, UnicodeDecodeError) as exc:
            self._json(400, {"error": str(exc)})
            return

        if parsed.path == "/api/state":
            try:
                self._json(200, set_user_state(self.server.db_path, payload))
            except sqlite3.Error as exc:
                self._json(400, {"error": str(exc)})
            return
        if parsed.path == "/api/sync":
            with _sync_lock:
                if _sync_status["running"]:
                    self._json(409, {"error": "sync already running",
                                     "status": dict(_sync_status)})
                    return
                _sync_status.update({
                    "running": True, "status": "running", "error": None,
                    "note": "queued", "page": 0, "pages": 0,
                    "written": 0, "unchanged": 0, "last_run_seen": 0,
                    "started": now_iso(), "finished": None,
                })
            max_pages = payload.get("max_pages")
            if not isinstance(max_pages, int) or isinstance(max_pages, bool):
                max_pages = None
            threading.Thread(
                target=web_sync_worker,
                args=(self.server.db_path, max_pages),
                daemon=True,
            ).start()
            self._json(202, {"started": True, "status": sync_status_snapshot()})
            return
        self._json(404, {"error": "not found"})


def cmd_serve(args) -> int:
    import webbrowser

    if not os.path.exists(args.db):
        print(f"no database at {args.db}; run init/sync first", file=sys.stderr)
        return 2
    server = ThreadingHTTPServer((args.host, args.port), IndexHandler)
    server.db_path = args.db
    server.token = args.token or os.environ.get("ISEKAI_TOKEN") or None
    server.index_html = (INDEX_HTML
        .replace("__TOKEN__", json.dumps(server.token or ""))
        .replace("__THEME__", get_user_state(args.db)["theme"]))
    host_label = "127.0.0.1" if args.host in ("0.0.0.0", "::") else args.host
    url = f"http://{host_label}:{args.port}/"
    print(f"serving {args.db} at {url}")
    print("press Ctrl-C to stop")
    if not args.no_browser:
        def open_tab():
            try:
                webbrowser.open_new_tab(url)
            except Exception as exc:
                print(f"could not open browser: {exc}", file=sys.stderr)
        threading.Timer(0.4, open_tab).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        server.server_close()
    return 0


# --------------------------------------------------------------------------- #
# Offline selftest
# --------------------------------------------------------------------------- #

def cmd_selftest(args) -> int:
    import http.client

    with tempfile.TemporaryDirectory(prefix="isekai-selftest-") as tmp:
        db = os.path.join(tmp, "test.db")
        conn, has_fts = init_db(db, verbose=False)
        sample = [
            {
                "id": 1, "idMal": 1, "title": {"romaji": "Test Isekai", "english": "Test Isekai", "userPreferred": "Test Isekai"},
                "description": "A hero is transported to another world.", "format": "TV",
                "status": "FINISHED", "seasonYear": 2020, "episodes": 12, "averageScore": 80,
                "popularity": 1000, "favourites": 100, "siteUrl": "https://anilist.co/anime/1",
                "genres": ["Fantasy"], "synonyms": ["Test"], "countryOfOrigin": "JP",
                "tags": [{"name": "Isekai", "rank": 90}],
                "startDate": {"year": 2020, "month": 1, "day": 1},
            },
            {
                "id": 2, "title": {"romaji": "Another World", "userPreferred": "Another World"},
                "description": "Reincarnation in a magical world.", "format": "MOVIE",
                "seasonYear": 2022, "averageScore": 75, "popularity": 500,
                "tags": [{"name": "Isekai", "rank": 70}], "genres": ["Adventure"],
                "startDate": {"year": 2022, "month": 5, "day": 5},
            },
        ]
        tally = {"written": 0, "unchanged": 0, "skipped": 0}
        for media in sample:
            upsert(conn, media, has_fts, tally)
        conn.commit()
        assert tally["written"] == 2, tally
        for media in sample:
            upsert(conn, media, has_fts, tally)
        conn.commit()
        assert tally["unchanged"] == 2, tally
        rows = search_rows(conn, has_fts, "world", limit=10)
        assert len(rows) >= 1, rows
        assert get_stats(db)["count"] == 2
        conn.close()

        server = ThreadingHTTPServer(("127.0.0.1", 0), IndexHandler)
        server.db_path = db
        server.token = None
        server.index_html = INDEX_HTML.replace("__TOKEN__", '""').replace("__THEME__", "newsprint")
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            conn_http = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
            conn_http.request("GET", "/api/health")
            response = conn_http.getresponse()
            body = json.loads(response.read().decode())
            assert response.status == 200 and body.get("ok") is True, body
            conn_http.request("GET", "/api/stats")
            response = conn_http.getresponse()
            body = json.loads(response.read().decode())
            assert body["count"] == 2, body
            conn_http.request("GET", "/api/search?q=world&limit=1&offset=1")
            response = conn_http.getresponse()
            body = json.loads(response.read().decode())
            assert response.status == 200 and isinstance(body, list), body
            conn_http.request("POST", "/api/state", json.dumps(
                {"theme": "moss", "bookmark_add": 1}).encode(),
                {"Content-Type": "application/json"})
            response = conn_http.getresponse()
            body = json.loads(response.read().decode())
            assert body["theme"] == "moss" and body["bookmarks"] == [1], body
            conn_http.request("GET", "/api/bookmarks")
            response = conn_http.getresponse()
            body = json.loads(response.read().decode())
            assert len(body) == 1 and body[0]["id"] == 1, body
            conn_http.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)
    print("SELFTEST: OK (schema, upsert, idempotence, search, offset, state, bookmarks, http)")
    return 0


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="isekai_indexer.py",
        description="Offline single-file isekai anime index (stdlib only, one SQLite DB)",
    )
    parser.add_argument("--db", default=DEFAULT_DB, help=f"SQLite database (default: {DEFAULT_DB})")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="create the schema idempotently").set_defaults(func=cmd_init)

    p = sub.add_parser("sync", help="fetch all isekai anime slowly and resumably")
    p.add_argument("--max-pages", type=int, help="limit this session (trickle); default: all pages")
    p.add_argument("--per-page", type=int, default=PAGE_SIZE, help=f"page size (default {PAGE_SIZE})")
    p.add_argument("--timeout", type=float, default=90.0, help="HTTP timeout in seconds")
    p.add_argument("--interval", type=float, default=MIN_INTERVAL,
                   help=f"seconds between requests, minimum 3.0 (default {MIN_INTERVAL})")
    p.add_argument("--restart", action="store_true", help="start from page 1 instead of checkpoint")
    p.set_defaults(func=cmd_sync)

    p = sub.add_parser("search", help="search the local index")
    p.add_argument("query", nargs="?", default="", help="search text")
    p.add_argument("--min-rank", type=int, help="minimum Isekai tag rank (0-100)")
    p.add_argument("--min-score", type=int, help="minimum average score (0-100)")
    p.add_argument("--offset", type=int, default=0, help="result offset")
    p.add_argument("--unwatched", action="store_true", help="exclude watched series")
    p.add_argument("--watched-only", action="store_true", help="show only watched series")
    p.add_argument("--format", help="format filter, e.g. TV, MOVIE, ONA")
    p.add_argument("--year", type=int, help="season year filter")
    p.add_argument("--limit", type=int, default=20, help="max results (default 20)")
    p.add_argument("--sort", default="relevance",
                   choices=["relevance", "popularity", "score", "favourites", "newest", "id"])
    p.add_argument("--json", action="store_true", help="emit JSON")
    p.add_argument("--json-full", action="store_true", help="emit JSON including raw_json")
    p.set_defaults(func=cmd_search)

    p = sub.add_parser("stats", help="show index statistics")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_stats)

    sub.add_parser("reindex", help="rebuild the full-text index").set_defaults(func=cmd_reindex)

    p = sub.add_parser("serve", help="serve the embedded web client")
    p.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1)")
    p.add_argument("--port", type=int, default=8080, help="port (default 8080)")
    p.add_argument("--token", help="optional bearer token required for all requests")
    p.add_argument("--no-browser", action="store_true", help="do not open the default browser")
    p.set_defaults(func=cmd_serve)

    sub.add_parser("selftest", help="offline end-to-end check").set_defaults(func=cmd_selftest)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except (sqlite3.Error, OSError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
