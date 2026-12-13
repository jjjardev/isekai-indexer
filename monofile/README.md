# Isekai Indexer — Monofile edition

The same offline isekai catalogue, packaged to run inside Monofile —
the Android app by jjjardev that runs single-file AI-generated apps
offline, each with its own private SQLite database. In Monofile these two files are also the bundled
first-use sample offered on an empty library.

| File | What it is |
|---|---|
| `isekai_index.html` | The catalogue UI as a hybrid Monofile app (HTML/JS + embedded Python, schema v12) |
| `isekai_indexer.py` | The CLI tool ported to Monofile (bridge storage, host fetch, no local server) |

The standalone tool in the repository root is unchanged and remains the
canonical desktop version (see the root `README.md`). This edition is
additive (spec §3.6.18 / AC-19, decision D29).

## Using it in Monofile

**Hybrid UI (recommended)**

1. Open `isekai_index.html` in Monofile (share it, pick it, or paste it).
2. The confirm sheet shows what it asks for: no permissions; network
   hosts `graphql.anilist.co` (sync) and `s4.anilist.co` (cover
   posters). Install/approve.
3. Press **SYNC INDEX** once — it syncs page by page at the same
   respectful ~3.5s pacing (checkpointed, resumable) into the app's
   private database, then runs fully offline.

Or, on a fresh Monofile install, install it straight from the empty
library's bundled-sample offer — same file, same confirm sheet.

**CLI port**

Open `isekai_indexer.py` in Monofile and use the run-options arguments
field exactly like the desktop CLI:

```text
sync --max-pages 3
search isekai --sort popularity --limit 20
stats
selftest
```

## What changed versus the standalone tool

| Aspect | Standalone (root) | Monofile edition |
|---|---|---|
| Storage | `isekai.db` sqlite file | Per-app bridge database (host-owned SQLite); no DB file access from app code |
| Schema | Created by `init_db` DDL | Declared as manifest migrations, schema v12 — same tables (`anime`, `sync_state`, `user_state`, `meta`) and same `user_state` keys, so themes/bookmarks behave identically |
| Network | Direct HTTPS from Python | Host-mediated fetch to approved hosts only (`graphql.anilist.co`); posters load from `s4.anilist.co` as approved image hosts |
| UI serving | `serve` starts a local HTTP server | No server: the hybrid page calls Python functions directly |
| Sync from UI | Background thread + `/api/sync` | Page-by-page loop in the page (Monofile has no threads/servers); checkpoint/resume semantics preserved |
| Themes & bookmarks | `user_state` table | Same table and keys, same eight themes |

Deliberately unchanged: the GraphQL query, normalization, content-hash
upserts, checkpoint/trickle semantics, rate-limit discipline, search
filters, and the editorial UI design.

## Data note

The two editions keep **separate databases**: the standalone
`isekai.db` file is not opened by Monofile, and a Monofile app's
database lives in the app's private storage (export-with-data produces
one file with the app plus its embedded database snapshot). Sync each
edition you use; on the phone, sync once and it stays offline.

## Keeping the copies in sync

These files are byte-identical copies of the sample bundled with
Monofile (hybrid UI v1.1.4) as of 2026-12-13. When the Monofile edition
changes, refresh both copies together so they cannot drift.

Licensed under this repository's MIT license (see `../LICENSE`).
Upstream data: AniList GraphQL API, as in the root README.
