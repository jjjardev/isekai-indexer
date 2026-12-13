"""Acceptance tests for the shipped single-file artifact (D11, D15, D17)."""

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_module():
    spec = importlib.util.spec_from_file_location("isekai_indexer", ROOT / "isekai_indexer.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def test_offline_selftest():
    module = load_module()
    assert module.cmd_selftest(None) == 0


def test_search_fallback_and_state(tmp_path):
    module = load_module()
    db = str(tmp_path / "artifact.db")
    conn, has_fts = module.init_db(db, verbose=False)
    media = {
        "id": 7,
        "title": {"romaji": "A Test World", "userPreferred": "A Test World"},
        "description": "Transported to another world.",
        "genres": ["Fantasy"],
        "tags": [{"name": "Isekai", "rank": 80}],
        "averageScore": 81,
        "siteUrl": "https://anilist.co/anime/7",
    }
    tally = {"written": 0, "unchanged": 0, "skipped": 0}
    module.upsert(conn, media, has_fts, tally)
    conn.commit()
    assert tally["written"] == 1

    assert module.search_rows(conn, has_fts, "world", limit=5)
    assert module.search_rows(conn, False, "world", limit=5)  # LIKE fallback
    assert module.search_rows(conn, has_fts, "world", limit=5, offset=1) == []
    module.set_user_state(db, {"theme": "moss", "bookmark_add": 7})
    assert module.get_user_state(db) == {"theme": "moss", "bookmarks": [7]}
    assert module.search_rows(conn, has_fts, "world", limit=5, hide_watched=True) == []
    assert len(module.search_rows(conn, has_fts, "world", limit=5, watched_only=True)) == 1
    conn.close()
    assert [row["id"] for row in module.bookmark_rows(db)] == [7]
    stats = module.get_stats(db)
    assert stats["count"] == 1
    assert stats["watched_count"] == 1 and stats["watched_percent"] == 100


def test_sync_failure_resumes_from_checkpoint(tmp_path, monkeypatch):
    module = load_module()
    db = str(tmp_path / "resume.db")
    module.init_db(db, verbose=False)
    conn = module.connect(db)
    module.set_state(conn, "last_page", 3)
    module.set_state(conn, "completed", "1")
    module.set_state(conn, "sync_failed", "0")
    conn.commit()
    conn.close()

    def boom(*args, **kwargs):
        raise RuntimeError("simulated failure")

    monkeypatch.setattr(module, "fetch_page", boom)
    try:
        module.perform_sync(db, interval=3.0)
    except RuntimeError:
        pass
    conn = module.connect(db)
    assert module.get_state(conn, "sync_failed") == "1"
    assert module.get_state(conn, "last_error") == "simulated failure"
    assert module.get_state(conn, "last_page") == "3"
    conn.close()

    seen = []

    def fake(page, per_page, timeout, interval):
        seen.append(page)
        return {"media": [], "pageInfo": {"hasNextPage": False}}

    monkeypatch.setattr(module, "fetch_page", fake)
    module.perform_sync(db, interval=3.0)
    assert seen[0] == 4, seen
    conn = module.connect(db)
    assert module.get_state(conn, "sync_failed") == "0"
    assert module.get_state(conn, "last_page") == "0"
    conn.close()


def test_sync_pacing_is_gentle():
    module = load_module()
    assert module.MIN_INTERVAL >= 3.5
    assert module.INTERVAL_JITTER > 0


def test_lean_payloads():
    module = load_module()
    assert "description" not in module.SEARCH_COLUMNS
    assert "raw_json" not in module.DETAIL_COLUMNS
    assert "raw_json" not in module.SEARCH_COLUMNS


def test_html_has_no_slop_and_ui_controls():
    module = load_module()
    html = module.INDEX_HTML
    for banned in ("gradient", "border-radius", "backdrop-filter", "emoji"):
        assert banned not in html.lower()
    for needed in ("id=\"syncbtn\"", "id=\"grid\"", "syncStatus", "data-theme",
                   "№", "Worlds Entered", "thresholdfill", "★", "☆", "--gold",
                   "id=\"viewFilter\"", "data-view=\"unentered\"", "data-view=\"entered\"",
                   "data-view=\"all\"", "width:34px", "font-size:20px",
                   "No unentered worlds match these filters", "Loading the index",
                   'role="dialog"', "aria-live", "id=\"sentinel\"",
                   "id=\"actionStatus\"", "id=\"clearFilters\"", "id=\"qclear\"",
                   "openrec", "dstar", "detail-head", "plainText",
                   "preventScroll:true", "closest('.saved')", "Index up to date",
                   "Every world is entered", "minmax(190px,1.5fr)", "white-space:nowrap",
                   "id=\"srStatus\"", "makeClose", "loadError", "setSentinel",
                   "radiogroup", "optimisticSaved", "__THEME__"):
        assert needed in html
    assert "all the isekai" not in html.lower()
    assert "__TOKEN__" in html  # token is injected as JSON at request time
