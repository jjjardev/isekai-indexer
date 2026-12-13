#!/usr/bin/env python3
# Monofile-Builder: 1
# Intent: Offline isekai anime index synced from AniList into your own private database
# App-Id: com.jjjardev.isekaiindexer
# App-Version: 1.0
# Schema-Version: 12
# Permissions: none
# Network: allowlist: graphql.anilist.co, s4.anilist.co
# Changelog: 1.0 Monofile port - bridge storage, host fetch, no local server
# monofile-manifest: {"id":"com.jjjardev.isekaiindexer","name":"Isekai Indexer","version":"1.0","minHost":"1.0","runtime":["python"],"permissions":[],"network":{"mode":"allowlist","allowlist":["graphql.anilist.co","s4.anilist.co"]},"schema":{"version":12,"migrations":[{"to":1,"sql":"CREATE TABLE anime (id INTEGER PRIMARY KEY, id_mal INTEGER, title_romaji TEXT, title_english TEXT, title_native TEXT, title_preferred TEXT, synonyms TEXT, description TEXT, type TEXT, format TEXT, status TEXT, season TEXT, season_year INTEGER, season_int INTEGER, episodes INTEGER, duration INTEGER, country TEXT, is_licensed INTEGER, source TEXT, hashtag TEXT, average_score INTEGER, mean_score INTEGER, popularity INTEGER, favourites INTEGER, trending INTEGER, is_adult INTEGER, start_date TEXT, end_date TEXT, site_url TEXT, cover_image TEXT, banner_image TEXT, isekai_tag_rank INTEGER, genres TEXT, tags TEXT, rankings TEXT, external_links TEXT, streaming_episodes TEXT, studios TEXT, characters TEXT, staff TEXT, raw_json TEXT, content_hash TEXT, fetched_at TEXT, source_updated_at INTEGER);"},{"to":2,"sql":"CREATE INDEX idx_anime_rank ON anime(isekai_tag_rank);"},{"to":3,"sql":"CREATE INDEX idx_anime_pop ON anime(popularity);"},{"to":4,"sql":"CREATE INDEX idx_anime_year ON anime(season_year);"},{"to":5,"sql":"CREATE INDEX idx_anime_start_date ON anime(start_date);"},{"to":6,"sql":"CREATE INDEX idx_anime_hash ON anime(content_hash);"},{"to":7,"sql":"CREATE TABLE sync_state (key TEXT PRIMARY KEY, value TEXT);"},{"to":8,"sql":"CREATE TABLE user_state (key TEXT PRIMARY KEY, value TEXT);"},{"to":9,"sql":"CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);"},{"to":10,"sql":"CREATE TABLE anime_fts (rowid INTEGER PRIMARY KEY, title TEXT, description TEXT, genres TEXT, synonyms TEXT);"},{"to":11,"sql":"INSERT INTO meta(key, value) VALUES ('schema', '1');"},{"to":12,"sql":"INSERT INTO meta(key, value) VALUES ('fts', 'like');"}]}}
"""
isekai_indexer.py — offline, single-file, zero-dependency isekai anime index.

One Python file. No pip packages. One SQLite database. All isekai anime from
AniList's Isekai tag, with the complete upstream Media object preserved.

Subcommands:
    init      create the schema (idempotent)
    sync      fetch all pages slowly, resume from the last checkpoint
    search    full-text + filtered search
    stats     honest index statistics
    reindex   rebuild the full-text index (LIKE mode: no-op report)
    selftest  offline end-to-end check against the bridge database

Example (Monofile run-options arguments field):
    sync --max-pages 3
    search isekai --sort popularity --limit 20
    stats
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import re
import sys
import monofile
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


# --------------------------------------------------------------------------- #
# Monofile storage adapter: the per-app bridge database stands in for the
# sqlite3 file. Statements are single SELECT/INSERT/UPDATE/DELETE calls;
# schema DDL lives in the manifest migrations above, never here.
# --------------------------------------------------------------------------- #

class BridgeError(Exception):
    pass


class OperationalError(BridgeError):
    pass


class Row(dict):
    def __getitem__(self, key):
        if isinstance(key, int):
            return list(self.values())[key]
        return super().__getitem__(key)


class Cursor:
    def __init__(self, rows=None, rowcount=-1):
        self._rows = [Row(r) if isinstance(r, dict) else r for r in (rows or [])]
        self.rowcount = rowcount
        self._i = 0

    def fetchone(self):
        if self._i >= len(self._rows):
            return None
        r = self._rows[self._i]
        self._i += 1
        return r

    def fetchall(self):
        out = self._rows[self._i:]
        self._i = len(self._rows)
        return out

    def __iter__(self):
        return iter(self._rows)


class BridgeConnection:
    def execute(self, sql, params=()):
        stmt = sql.strip()
        if stmt.upper().startswith("PRAGMA"):
            return Cursor()
        first = stmt.split(None, 1)[0].upper().rstrip(";") if stmt else ""
        if first in ("CREATE", "DROP", "ALTER"):
            raise OperationalError("DDL is declared in the manifest migrations")
        if first in ("SELECT", "WITH"):
            rows = monofile.db.query(sql, list(params))
            return Cursor(rows=rows if isinstance(rows, list) else [])
        res = monofile.db.query(sql, list(params))
        affected = res.get("affected", -1) if isinstance(res, dict) else -1
        return Cursor(rowcount=affected)

    def executemany(self, sql, seq):
        res = monofile.db.executemany(sql, [list(p) for p in seq])
        affected = res.get("affected", -1) if isinstance(res, dict) else -1
        return Cursor(rowcount=affected)

    def commit(self):
        pass

    def close(self):
        pass


def connect(db_path=None):
    return BridgeConnection()


def _sleep(seconds):
    monofile.net.sleep(float(seconds))


def _db_ready() -> bool:
    try:
        return connect().execute(
            "SELECT value FROM meta WHERE key='schema'").fetchone() is not None
    except BridgeError:
        return False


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

def fts_mode(conn: BridgeConnection) -> str:
    row = conn.execute("SELECT value FROM meta WHERE key='fts'").fetchone()
    return row["value"] if row else "none"


def init_db(db_path=None, verbose=True):
    """Schema is created by the manifest migrations at install time.
    The bridge connection is stateless; verify/record meta rows only."""
    conn = connect()
    try:
        row = conn.execute("SELECT value FROM meta WHERE key='schema'").fetchone()
    except BridgeError:
        row = None
    if row is None:
        conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('schema', ?)",
                     (str(SCHEMA_VERSION),))
        conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('fts', 'like')")
        conn.commit()
    if verbose:
        print(f"db=monofile-bridge schema={SCHEMA_VERSION} fts=like")
    return conn, False


def get_state(conn: BridgeConnection, key: str, default=None):
    row = conn.execute("SELECT value FROM sync_state WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def set_state(conn: BridgeConnection, key: str, value) -> None:
    conn.execute(
        "INSERT INTO sync_state(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )


def fts_delete(conn: BridgeConnection, media_id: int) -> None:
    conn.execute("DELETE FROM anime_fts WHERE rowid=?", (media_id,))


def fts_insert(conn: BridgeConnection, row: dict) -> None:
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


def upsert(conn: BridgeConnection, media: dict, has_fts: bool, tally: dict,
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


def _throttle(interval: float = MIN_INTERVAL) -> None:
    global _last_call
    target = max(3.0, interval) + random.uniform(0, INTERVAL_JITTER)
    wait = target - (time.monotonic() - _last_call)
    if wait > 0:
        _sleep(wait)
    _last_call = time.monotonic()


def fetch_page(page: int, per_page: int, timeout: float, interval: float = MIN_INTERVAL) -> dict:
    """POST one GraphQL page through the host fetch bridge (AniList host
    must be approved in the manifest allowlist). Honors rate-limit
    headers and retries gently."""
    body = json.dumps({"query": MEDIA_QUERY, "variables": {"page": page, "perPage": per_page}})
    last_error = "unknown error"
    for attempt in range(MAX_RETRIES + 1):
        _throttle(interval)
        try:
            resp = monofile.net.post(
                API_URL, body,
                {"Content-Type": "application/json", "Accept": "application/json",
                 "User-Agent": USER_AGENT},
                timeout=timeout,
            )
        except RuntimeError as exc:
            last_error = str(exc)
            resp = None
        if resp is not None:
            status = int(resp.get("status") or 0)
            headers = resp.get("headers") or {}
            text = resp.get("text") or ""
            if status == 429:
                retry_after = headers.get("retry-after", "30")
                try:
                    delay = float(retry_after)
                except (TypeError, ValueError):
                    try:
                        delay = max(2.0, parsedate_to_datetime(retry_after).timestamp() - time.time())
                    except (TypeError, ValueError, OverflowError):
                        delay = 30.0
                print(f"429 from AniList; waiting {delay:.0f}s", file=sys.stderr)
                _sleep(min(delay, 120.0))
                continue
            if status >= 500:
                last_error = f"HTTP {status}: {text[:200]}"
            elif status != 200:
                raise RuntimeError(f"HTTP {status}: {text[:200]}")
            else:
                try:
                    payload = json.loads(text)
                except ValueError as exc:
                    raise RuntimeError("bad upstream response: not JSON") from exc
                if not isinstance(payload, dict):
                    raise RuntimeError("malformed upstream response")
                remaining = headers.get("x-ratelimit-remaining")
                try:
                    remaining_count = int(remaining) if remaining is not None else None
                except ValueError:
                    remaining_count = None
                if remaining_count is not None and remaining_count <= 2:
                    reset = headers.get("x-ratelimit-reset")
                    delay = 30.0
                    if reset:
                        try:
                            delay = max(3.0, float(reset) - time.time() + 1)
                        except ValueError:
                            pass
                    delay = min(delay, 120.0)
                    print(f"rate budget low ({remaining_count} left); resting {delay:.0f}s",
                          file=sys.stderr)
                    _sleep(delay)
                    _last_call = time.monotonic()
                if payload.get("errors"):
                    message = payload["errors"][0].get("message", "GraphQL error")
                    raise RuntimeError(f"AniList GraphQL error: {message}")
                data = payload.get("data")
                page_obj = data.get("Page") if isinstance(data, dict) else None
                if not isinstance(page_obj, dict):
                    raise RuntimeError("malformed upstream response: no Page object")
                return page_obj
        if attempt < MAX_RETRIES:
            delay = min(3.0 * (2 ** attempt), 60.0)
            print(f"retry {attempt + 1}/{MAX_RETRIES} in {delay:.0f}s: {last_error}",
                  file=sys.stderr)
            _sleep(delay)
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
        except BridgeError:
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
    conn: BridgeConnection,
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
        except OperationalError:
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
    except OperationalError as exc:
        message = str(exc).lower()
        if fts_match and ("fts5" in message or "match" in message or "no such column" in message):
            # Only genuine FTS problems fall back; other SQL bugs must surface.
            return search_rows(conn, False, query, min_rank, min_score, fmt, year,
                               limit, sort, full, offset, hide_watched, watched_only)
        raise


def cmd_search(args) -> int:
    if not _db_ready():
        print("no database yet; run init first", file=sys.stderr)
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
    size = 0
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
    except OperationalError:
        # Older DBs without the UI table simply have default state.
        theme, bookmarks = THEMES[0], []
    finally:
        conn.close()
    return {"theme": theme, "bookmarks": sorted(bookmarks)}


def set_user_state(db_path: str, payload: dict) -> dict:
    conn = connect(db_path)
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
    if not _db_ready():
        print("no database yet; run init first", file=sys.stderr)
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
        print("db bytes:    native Monofile database")
    return 0


def cmd_reindex(args) -> int:
    conn, has_fts = init_db(args.db, verbose=False)
    if not has_fts:
        print("reindex skipped: bridge database uses LIKE search (no FTS table)")
        conn.close()
        return 0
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


# --------------------------------------------------------------------------- #
# Offline selftest
# --------------------------------------------------------------------------- #

def cmd_selftest(args) -> int:
    conn, has_fts = init_db(args.db, verbose=False)
    sample = [
            {
                "id": 999999001, "idMal": 999999001, "title": {"romaji": "Test Isekai", "english": "Test Isekai", "userPreferred": "Test Isekai"},
                "description": "A hero is transported to another world.", "format": "TV",
                "status": "FINISHED", "seasonYear": 2020, "episodes": 12, "averageScore": 80,
                "popularity": 1000, "favourites": 100, "siteUrl": "https://anilist.co/anime/1",
                "genres": ["Fantasy"], "synonyms": ["Test"], "countryOfOrigin": "JP",
                "tags": [{"name": "Isekai", "rank": 90}],
                "startDate": {"year": 2020, "month": 1, "day": 1},
            },
            {
                "id": 999999002, "title": {"romaji": "Another World", "userPreferred": "Another World"},
                "description": "Reincarnation in a magical world.", "format": "MOVIE",
                "seasonYear": 2022, "averageScore": 75, "popularity": 500,
                "tags": [{"name": "Isekai", "rank": 70}], "genres": ["Adventure"],
                "startDate": {"year": 2022, "month": 5, "day": 5},
            },
        ]
    tally = {"written": 0, "unchanged": 0, "skipped": 0}
    try:
        for media in sample:
            upsert(conn, media, has_fts, tally)
        assert tally["written"] == 2, tally
        for media in sample:
            upsert(conn, media, has_fts, tally)
        assert tally["unchanged"] == 2, tally
        rows = search_rows(conn, has_fts, "world", limit=10)
        assert len(rows) >= 1, rows
        assert get_stats(args.db)["count"] >= 2
        assert get_user_state(args.db)["theme"] in THEMES
    finally:
        for media in sample:
            conn.execute("DELETE FROM anime WHERE id=?", (media["id"],))
        conn.commit()
        conn.close()
    print("SELFTEST: OK (bridge schema, upsert, idempotence, search, cleanup)")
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

    p = sub.add_parser("sync", help="fetch isekai anime from AniList slowly and resumably (use --max-pages to trickle)")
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


    sub.add_parser("selftest", help="offline end-to-end check").set_defaults(func=cmd_selftest)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return int(args.func(args))
    except (BridgeError, OSError, RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
