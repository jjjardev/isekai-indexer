# isekai-indexer

**Offline, single-file, zero-dependency isekai anime index.**

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/Python-stdlib_only-3776AB?logo=python&logoColor=white" alt="Python standard library only">
  <img src="https://img.shields.io/badge/SQLite-1_file-003B57?logo=sqlite&logoColor=white" alt="Single SQLite database">
</p>

Author/owner: **jjjardev** (Jessie James Jarder)
Built with TAUNT 0.1.13 (pure markdown + Python; no harness APIs).

One Python file (`isekai_indexer.py`), no pip packages, one SQLite database
(`isekai.db`). Indexes every anime in AniList's Isekai tag with the complete
upstream Media object preserved as JSON. Sync is slow, resumable, and
idempotent; refresh skips unchanged rows by content hash.

## Quick start

```bash
python3 isekai_indexer.py stats
python3 isekai_indexer.py search "Re:Zero" --min-rank 70 --limit 10
python3 isekai_indexer.py sync                 # full refresh
python3 isekai_indexer.py sync --max-pages 2   # trickle session
python3 isekai_indexer.py serve --port 8080    # http://127.0.0.1:8080
python3 isekai_indexer.py selftest
```

## Web UI

<p align="center">
  <img src="docs/screenshot-serve.png" alt="Isekai Index web UI: cover grid, filter toolbar, eight themes and Worlds Entered tracker" width="860">
</p>

`serve` opens an editorial-index catalogue: a cover-plate grid with infinite
scroll, numbered entries, and a filter toolbar (search, order, format, year,
Isekai rank, minimum score). Eight paper-and-ink palettes are switchable with
`1`–`8`; `/` focuses search and `Esc` closes the record panel. The sidebar is a
watched-series tracker — *Worlds Entered* — showing `N of M worlds` and a
hairline threshold; starring an entry marks that world as entered (☆ → ★ in yellow).
The same star lives in the record panel, on each card, and in the sidebar, so a
world can be entered or returned without losing your place. The **View** filter
has three states — Unentered (default), Entered, and All — with clear-search and
clear-filter controls for quick recovery.
Progress is series-level, never per episode, and the goal is implied rather than
stated. Theme and watched state live in the same SQLite file (`user_state`), so
they survive restarts without a sidecar file.

No gradients, glow cards, rounded frosted panels, or emoji — serif display,
hairline rules, small-caps labels, and square-cornered 2:3 cover plates (D16,
D23). Records are keyboard-operable and the record panel is a focus-trapped
dialog.

The **SYNC INDEX** button (or `POST /api/sync`, progress at
`GET /api/sync/status`) refreshes the same database in the background using the
resumable, deliberately gentle sync path: ~3.5s between requests with jitter,
automatic resting when the rate budget drops, and gentle backoff. A failed sync
is checkpointed, auto-retried after 30s and 60s, and the **RESUME INDEX** button
continues from the saved page instead of restarting. Only one sync may run at a
time. CLI users can tune this with `sync --interval` (minimum 3.0s). `serve`
opens the UI in your default browser automatically; use `--no-browser` for
headless use. The eight palettes are `newsprint`, `sepia`, `night`, `coal`,
`oxblood`, `indigo`, `moss`, and `blueprint`.

Internet deployment is supported now: `--host 0.0.0.0 --token <secret>` (token
also read from `ISEKAI_TOKEN`) behind a reverse proxy — no code rewrite.

## Monofile edition

A Monofile (Android) edition lives in [`monofile/`](monofile/README.md):
the same catalogue as a hybrid single-file app (`monofile/isekai_index.html`)
plus a CLI port (`monofile/isekai_indexer.py`), for running inside the
Monofile app with its own private database — there it is also the bundled
first-use sample. It shares the schema-v12 tables and `user_state` keys with
the standalone tool, but storage goes through the host bridge database
instead of a local sqlite file, network goes through the host's
allowlisted fetch (`graphql.anilist.co` for sync, `s4.anilist.co` for
cover posters), and the hybrid page replaces `serve` (no local server;
sync runs page by page in the page). The standalone tool above is
unchanged. See [`monofile/README.md`](monofile/README.md) for the full
difference list and data notes (the two editions keep separate databases).

## Layout

| Path | Purpose |
|---|---|
| `isekai_indexer.py` | the entire standalone tool (stdlib only) |
| `monofile/` | Monofile edition: hybrid UI + CLI port for the Monofile Android app (see `monofile/README.md`) |
| `isekai.db` | the one SQLite database (gitignored runtime state) |
| `spec/spec.md` | frozen normative contract |
| `spec/decisions.md` | append-only decision log |
| `spec/amendments/` | recorded post-freeze diffs |
| `tests/test_artifact.py` | acceptance tests for the artifact |

## Contract

Frozen at D20; complete context 100%; 7/7 verified research claims. The frozen
spec records the Oracle waiver for AniList's educational-use clause, the
rate-limited trickle policy (D2), the series-level watched tracker (D19), and
the isekai portal/threshold design language (D20). TAUNT's toolkit machinery,
vault, and gate receipts were used to build this project and are intentionally
kept out of the published repository.

MIT license. Upstream data: AniList GraphQL API; architecture reference:
[smoltome](https://github.com/smolfiddle/smoltome).
