# isekai-indexer — Normative Specification

| Field | Value |
|---|---|
| Artifact | `isekai_indexer.py` + one SQLite DB |
| Date | 2026-12-04 |
| Status | FROZEN (revision 0) |
| Decisions | D1–D31 |
| Toolkit version | 0.1.13 |
| Author | jjjardev (Oracle) |
Context completeness: 100%

## 0. How to Read This Spec

The Builder MUST conform to every normative statement or raise a spec query citing a decision number (D20). OPEN markers are absent (D52). Every normative statement cites a decision.

## 1. Goals and Non-Goals

- G-1. Build an offline index of **all** isekai anime that ever exist in the upstream database, with complete metadata (D3, D9).
- G-2. Ship exactly one Python file, zero third-party dependencies, and exactly one SQLite database (D6).
- G-3. Make sync slow, respectful, resumable, and idempotent (D2, D8).
- G-4. Make internet deployment a future host/port decision, not a rewrite (D4).
- NG-1. The tool MUST NOT index manga or light novels as separate records (D5).
- NG-2. The tool MUST NOT depend on any pip package, config file, or sidecar data file (D6).

## 2. Evidence and Policy Anchor

"Hoarding or mass collection of data from the AniList API is strictly prohibited." [V#1]

"Using the AniList API as a backup or data storage service is strictly prohibited." [V#1]

The Oracle has waived this prohibition for this personal educational project and mandated a rate-limited trickle sync (D2). The Builder MUST implement the rate-limit and checkpoint controls in §3.4 as the condition of that waiver.

## 3. Normative Behavior

### 3.1 Packaging
- 3.1.1. The artifact MUST be a single executable Python file named `isekai_indexer.py` (D6).
- 3.1.2. The file MUST import only the Python standard library (D6, D11).
- 3.1.3. The default database MUST be `isekai.db` in the current directory and MUST be overridable with `--db` (D9).

### 3.2 Data source and scope
- 3.2.1. Sync MUST query `https://graphql.anilist.co` with `Page(page, perPage)` and `media(type: ANIME, tag_in: ["Isekai"], sort: ID)` (D2).
- 3.2.2. Sync MUST ingest every returned anime with no tag-rank filter (D3).
- 3.2.3. The request MUST include, at minimum: id, idMal, title variants, synonyms, description, dates, season, format, status, episodes, duration, source, country, scores, popularity, favourites, genres, tags, rankings, external links, streaming episodes, studios, up to five characters and five staff, cover and banner images, and siteUrl (D1, D9).
- 3.2.4. The `Isekai` tag rank MUST be extracted into a normalized column (D3).

### 3.3 Storage
- 3.3.1. One SQLite database MUST hold all state: `anime`, `anime_fts`, `sync_state`, and `meta` (D9).
- 3.3.2. The complete upstream Media object MUST be stored verbatim as JSON in `raw_json` (D9).
- 3.3.3. Each row MUST store a SHA-256 `content_hash` and `fetched_at`; re-syncing an unchanged row MUST NOT rewrite it (D8, D9).
- 3.3.4. The DB MUST use WAL, `synchronous=NORMAL`, and an in-memory temp store (D6).
- 3.3.5. Full-text search MUST use FTS5 with a LIKE fallback when FTS5 is unavailable (D9, D11).
- 3.3.6. A `user_state` table in the same DB MUST store the selected theme and bookmarks as key/value rows; no sidecar state file is allowed (D15).

### 3.4 Sync discipline
- 3.4.1. Loop termination MUST use `pageInfo.hasNextPage` only (D7).
- 3.4.2. At least 2.1 seconds MUST elapse between upstream requests during normal operation (D8).
- 3.4.3. A 429 response MUST honor `Retry-After` and back off with bounded retries; exhausted retries MUST stop cleanly with the checkpoint preserved (D8).
- 3.4.4. `sync_state` MUST be committed after every successfully written page so an interrupted run resumes at the next page (D8).
- 3.4.5. `sync` MUST default to all pages; `--max-pages N` MUST bound a session for trickle use (D3, D10).
- 3.4.6. A trickle session on a completed index MUST start at `last_page + 1`; on upstream exhaustion it MUST set `completed=1` and reset `last_page=0` so the next trickle starts a fresh cycle. An unrestricted sync MUST still refresh from page 1 (D18).
- 3.4.7. Two consecutive empty pages that still claim `hasNextPage` MUST abort the sync as an error rather than loop forever (D18).
- 3.4.8. Sync MUST pace requests at 3.5s or more by default with jitter, slow down when `X-RateLimit-Remaining` is 2 or less, and accept a configurable `--interval` floored at 3.0s; rate-limit compliance outranks speed (D26).
- 3.4.9. Failed syncs MUST persist `sync_failed` and `last_error` while preserving the checkpoint; the next run MUST resume from that page. Web sync MUST auto-retry up to three attempts with 30s and 60s waits and expose the countdown in status (D27).

### 3.5 Command surface
- 3.5.1. `init` MUST create the schema idempotently (D10).
- 3.5.2. `sync` MUST populate and update the index (D10).
- 3.5.3. `search` MUST support a text query plus `--min-rank`, `--format`, `--year`, `--limit`, `--sort`, and `--json` (D10).
- 3.5.4. `stats` MUST report indexed count, last sync, and DB size honestly (D10, D11).
- 3.5.5. `reindex` MUST rebuild the FTS index from `anime` (D10).
- 3.5.6. `serve` MUST start a `ThreadingHTTPServer` bound to 127.0.0.1 by default, with `--host` and `--port` overrides (D4, D6, D10).
- 3.5.7. `selftest` MUST exercise schema, upsert, idempotence, search, stats, and HTTP on a temporary DB with no network (D11).
- 3.5.8. `serve` MUST open the default browser to the UI on startup unless `--no-browser` is given, so headless use remains possible (D17).

### 3.6 Web surface
- 3.6.1. The HTML, CSS, and JavaScript client MUST be embedded as string constants in the single Python file (D6).
- 3.6.2. The server MUST expose `/api/stats`, `/api/search`, `/api/anime/<id>`, and `/api/health` (D10).
- 3.6.3. All upstream text rendered in the browser MUST be escaped or inserted via `textContent` (D6).
- 3.6.4. The embedded client MUST render a cover grid with infinite scroll and a filter toolbar for format, year, minimum score, minimum Isekai rank, and sort (D15).
- 3.6.5. It MUST provide eight themes, a bookmark/watchlist toggle with a saved-titles sidebar, and keyboard shortcuts: `/` focuses search, `Esc` closes panels, `1`–`8` select themes (D15).
- 3.6.6. The API MUST support `offset` pagination, `GET`/`POST /api/state`, and `GET /api/bookmarks` (D15).
- 3.6.7. The design language MUST be "editorial index": paper-and-ink palette, serif display type, numbered entries, hairline rules, small-caps labels, square cover plates. Gradients, glow cards, rounded frosted panels, and emoji MUST NOT be used; the eight themes are palette variants of this one system (D16).
- 3.6.8. The API MUST expose `POST /api/sync` to start a background full refresh and `GET /api/sync/status` to report progress. Only one sync may run at a time and a second request MUST be refused cleanly. The UI MUST offer a sync control with visible progress (D17).
- 3.6.9. The saved list MUST be a watched-series tracker: the count of watched series that exist in the index divided by the total indexed series count, rendered as a percentage with a hairline meter. There MUST be no per-episode progress and no aspirational copy in the UI (D19).
- 3.6.10. The tracker MUST use portal/threshold language — "Worlds Entered", "N of M worlds", a hairline threshold — and MUST NOT state the watch-everything goal explicitly (D20).
- 3.6.11. The watched bookmark MUST be a star at the upper-right of the cover plate: ☆ unwatched, ★ in yellow when entered (D21, superseding D20 glyphs only).
- 3.6.12. The toolbar MUST offer a HIDE ENTERED toggle, ON by default, excluding watched series from results; the API accepts `hide_watched=1` and the CLI `--unwatched` (D22).
- 3.6.13. The watched star MUST have a 34 px hit area and a 20 px glyph (D22).
- 3.6.14. Cover plates are square-cornered 2:3 portrait images (clarifying D16); records and saved rows MUST be keyboard-operable; the detail panel MUST be a modal dialog with focus move/restore; starring and background sync MUST NOT jump scroll; status regions MUST be aria-live (D23).
- 3.6.15. The filter toolbar MUST offer a three-way view control: UNENTERED (default), ENTERED, ALL; the API accepts `view=unentered|entered|all` with `hide_watched=1` as a legacy alias, and the CLI gains `--watched-only` (D24).
- 3.6.16. Star state MUST update optimistically across grid, sidebar and dialog with rollback on failure; the record dialog MUST contain the watched control; empty states and filter clearing MUST be explicit; sync completion MUST refresh the grid (D25).
- 3.6.17. The client MUST prevent infinite fetch-retry loops, keep the dialog close control stable across records, announce through one live region, avoid theme flash, use radiogroup semantics for the view filter, and preserve scroll on sync refresh (D28).
- 3.6.18. A Monofile edition MAY ship under `monofile/` alongside the standalone artifact (hybrid UI plus CLI port for the Monofile Android host); it MUST NOT change standalone behaviour, the CLI/`serve` surface, or schema semantics (schema v12 tables and `user_state` keys are shared), and its storage/network differences MUST be documented in `monofile/README.md` (D29).
- 3.6.19. Repository ownership and author identity are jjjardev under the JJJARDEV namespace, superseding the ownership clause of D14; this changes no artifact behaviour (D30).
- 3.6.20. Current-facing documents MUST NOT name the predecessor toolkit or the companion project; the predecessor toolkit is described only as an unreleased variant of TAM (D31).

## 4. Error Handling

| Condition | Required behavior | Decision |
|---|---|---|
| Corrupt DB | Clean error, no traceback | D11 |
| Network failure | Bounded retry, checkpoint preserved, clean stop | D8 |
| HTTP 429 | Honor Retry-After, back off, resume later | D8 |
| FTS5 unavailable | LIKE fallback, warn once | D9 |
| Empty DB | `search` returns no rows; `stats` reports zero | D11 |
| Duplicate sync | Content hash prevents rewrite | D8 |

## 5. Acceptance Criteria

- AC-1. `python3 isekai_indexer.py selftest` passes offline (D11).
- AC-2. No import outside the standard library (D6).
- AC-3. `sync --max-pages 1 --db <temp>/x.db` stores at least 50 anime with non-null `raw_json` (D2, D9, D12).
- AC-4. A second identical sync rewrites zero rows (D8).
- AC-5. `search "isekai"` returns rows and `--json` emits valid JSON (D10).
- AC-6. `serve` answers `/api/health` and `/api/stats` from the embedded client (D6, D10).
- AC-7. `stats` count matches `SELECT count(*) FROM anime` (D11).
- AC-8. `user_state` persists a theme and bookmarks across server restarts (D15).
- AC-9. `/api/search` supports `offset` and `/api/bookmarks` returns saved rows (D15).
- AC-10. The rendered client uses serif display type, hairline rules, and no gradients (D16).
- AC-11. Web sync updates the same DB through the checkpointed sync path and refuses a concurrent second sync (D17).
- AC-12. Sequential trickle sessions fetch successive pages, and an empty-page loop is bounded (D18).
- AC-13. `stats` reports `watched_count` and `watched_percent` over indexed IDs only, and the UI shows them without aspirational text (D19).
- AC-14. The tracker uses portal/threshold language with a yellow ★ bookmark and no stated watch-everything goal (D20, D21).
- AC-15. HIDE ENTERED defaults on and removes watched IDs from results; star hit area is at least 34 px (D22).
- AC-16. Records are keyboard-operable, the detail panel restores focus on close, and no UI action jumps scroll (D23).
- AC-17. ENTERED view returns only watched indexed IDs and is mutually exclusive with UNENTERED (D24).
- AC-18. The same watched control works from card, sidebar and dialog without scroll jumps or stale stars (D25).
- AC-19. The `monofile/` edition parses as valid Monofile hybrid/python apps at schema version 12, and the standalone CLI, `serve` UI, database, and test suite are unchanged (D29).
- AC-20. Identity documents (README author line, LICENSE copyright, spec header) name jjjardev as author/owner, and the standalone and Monofile editions behave as specified in AC-19 (D30).
- AC-21. README, .gitignore, the spec evidence list, and code comments contain no predecessor-toolkit or companion-project names, and the gates and test suite pass (D31).

## 6. Open Questions

None. (D52)

## Source Links

[#1] AniList Terms of Use — https://docs.anilist.co/guide/terms-of-use
[#2] AniList Rate Limiting — https://docs.anilist.co/guide/rate-limiting
[#3] AniList Pagination — https://docs.anilist.co/guide/graphql/pagination
[#4] companion single-file indexer README cited in D6 (full citation retained in the research vault)
