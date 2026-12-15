from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from psycopg_pool import PoolTimeout

from worker_health.pool_classifier_web import app as app_module
from worker_health.pool_classifier_web.app import create_app
from worker_health.pool_classifier_web.registry import Pool
from worker_health.pool_classifier_web.storage import SqliteStorage


API_PATH = "/api/v1/pools/provisioner/worker-type/utilization"
SUMMARY_PATH = f"{API_PATH}/summary"
FAILURES_PATH = "/api/v1/pools/provisioner/worker-type/failures"
WORKERS_PATH = "/api/v1/pools/provisioner/worker-type/workers"
API_START = datetime(2026, 7, 21, 10, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _clear_process_local_overview_cache():
    app_module._reset_overview_cache()
    yield
    app_module._reset_overview_cache()


def _api_storage(tmp_path, available=True, coverage_minutes=60):
    storage = SqliteStorage("provisioner/worker-type", tmp_path)
    storage.init_schema()
    end = API_START + timedelta(minutes=coverage_minutes)
    for source in ("task_runs", "worker_availability"):
        storage.record_collection_coverage(source, API_START.isoformat(), True, 3600)
        storage.record_collection_coverage(source, end.isoformat(), True, 3600)
    storage.record_worker_availability_transition(
        "worker-1",
        "group-1",
        available,
        False,
        API_START.isoformat(),
        None,
        "online" if available else "contact_timeout",
        API_START.isoformat(),
        API_START.isoformat(),
    )
    if available:
        storage.record_task_result(
            "task-1",
            "worker-1",
            0,
            "completed",
            None,
            None,
            (API_START + timedelta(minutes=15)).isoformat(),
            (API_START + timedelta(minutes=45)).isoformat(),
            (API_START + timedelta(minutes=45)).isoformat(),
        )
    storage.commit()
    return storage


def _api_client(monkeypatch, storage, availability_mode="recent_contact"):
    classifier = SimpleNamespace(storage=storage, availability_mode=availability_mode)
    monkeypatch.setattr(
        app_module,
        "_get_classifier",
        lambda provisioner, worker_type: (
            classifier
            if (provisioner, worker_type) == ("provisioner", "worker-type")
            else None
        ),
    )
    app = create_app()
    app.config["TESTING"] = True
    return app.test_client()


def test_web_classifier_disables_terminal_progress(monkeypatch):
    pool = SimpleNamespace(provisioner="provisioner", worker_type="worker-type", availability_mode="recent_contact")
    constructor_args = []

    class Classifier:
        def __init__(self, **kwargs):
            constructor_args.append(kwargs)

        def _init_db(self):
            pass

    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: pool)
    monkeypatch.setattr(app_module, "PostgresStorage", lambda **_kwargs: object())
    monkeypatch.setattr(app_module, "PoolClassifier", Classifier)
    app_module._classifiers.clear()

    assert app_module._get_classifier("provisioner", "worker-type") is not None
    assert constructor_args[0]["show_progress"] is False
    app_module._classifiers.clear()


def test_favicon_serves_svg_icon():
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/favicon.ico")

    assert response.status_code == 200
    assert response.content_type.startswith("image/svg+xml")
    assert b"<svg" in response.data


def test_not_found_page_uses_shared_header_and_overview_link():
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/not-a-real-page")

    assert response.status_code == 404
    assert response.content_type.startswith("text/html")
    assert b'<header class="site-header">' in response.data
    assert b'<span class="site-title">Not found</span>' in response.data
    assert "404 — Page not found".encode() in response.data
    assert b"The page may have moved, or the URL may be incomplete." in response.data
    assert b'<a href="/">Return to overview</a>' in response.data


def _fleet_activity_snapshot(summary):
    return {
        "source_at": "2026-08-17T12:00:00+00:00",
        "generated_at": "2026-08-17T12:01:00+00:00",
        "payload": {
            "fleet_activity": {
                "version": app_module.FLEET_ACTIVITY_SNAPSHOT_VERSION,
                "source_at": "2026-08-17T12:00:00+00:00",
                "generated_at": "2026-08-17T12:01:00+00:00",
                "reporting_windows": {},
                "summary": summary,
            },
        },
    }


def _fleet_activity_summary():
    return {
        "data_start": "2026-07-01T00:00:00+00:00",
        "data_through": "2026-08-17T12:00:00+00:00",
        "windows": {
            name: {"task_runs": 12, "machine_seconds": 365 * 86400, "coverage_pct": 80}
            for name in app_module.TEAM_ACTIVITY_WINDOWS
        },
    }


def test_activity_serves_compatible_overview_snapshot_without_live_aggregate(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: [])
    monkeypatch.setattr(app_module, "_read_dashboard_snapshot", lambda *_args: _fleet_activity_snapshot(_fleet_activity_summary()))
    monkeypatch.setattr(app_module, "team_activity_summary", lambda *_args: pytest.fail("must use snapshot"))
    app = create_app()
    app.config["TESTING"] = True

    response = app.test_client().get("/activity")

    assert response.status_code == 200
    assert b"12" in response.data
    assert b"1.0 machine-years" in response.data
    assert b"Fleet Activity snapshot from completed scan: 2026-08-17T12:00:00+00:00" in response.data


def test_activity_falls_back_to_live_aggregate_for_incompatible_snapshot(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: [])
    snapshot = _fleet_activity_snapshot(_fleet_activity_summary())
    snapshot["payload"]["fleet_activity"]["version"] = 999
    monkeypatch.setattr(app_module, "_read_dashboard_snapshot", lambda *_args: snapshot)
    calls = []

    def live_summary(_dsn, _pool_ids, _windows):
        calls.append(True)
        return _fleet_activity_summary()

    monkeypatch.setattr(app_module, "team_activity_summary", live_summary)
    app = create_app()
    app.config["TESTING"] = True

    response = app.test_client().get("/activity")

    assert response.status_code == 200
    assert calls == [True]
    assert b"Fleet Activity snapshot from completed scan" not in response.data


def test_pool_html_returns_service_unavailable_when_database_pool_times_out(monkeypatch, caplog):
    pool = Pool("display", "provisioner", "worker-type", "*/15 * * * *")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: pool)
    monkeypatch.setattr(app_module, "_read_dashboard_snapshot", lambda *_args: None)
    monkeypatch.setattr(
        app_module,
        "_get_classifier",
        lambda *_args: SimpleNamespace(
            render_html=lambda **_kwargs: (_ for _ in ()).throw(PoolTimeout("connection timed out")),
        ),
    )
    app = create_app()
    app.config["TESTING"] = True

    with caplog.at_level(logging.WARNING, logger="worker_health.pool_classifier_web.app"):
        with app.test_client() as client:
            response = client.get("/pools/provisioner/worker-type")

    assert response.status_code == 503
    assert b"Database temporarily unavailable" in response.data
    assert b"Please try again shortly" in response.data
    assert "database request failed: connection timed out" in caplog.text


@pytest.mark.parametrize("saved_css", ["", '<style id="pool-dashboard-styles">obsolete palette</style>'])
def test_pool_html_serves_complete_snapshot_without_constructing_a_classifier(monkeypatch, saved_css):
    pool = Pool("display", "provisioner", "worker-type", "*/15 * * * *")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: pool)
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": "2026-07-31T12:00:00+00:00",
            "generated_at": "2026-07-31T12:01:00+00:00",
            "payload": {
                "detail_html": (
                    f'<html><head>{saved_css}</head><body><header class="site-header"><nav class="menu-popover" '
                    'aria-label="Global navigation"><a href="/">Overview</a></nav></header>'
                    'saved detail<p class="footer">generated on test</p></body></html>'
                ),
            },
        },
    )
    monkeypatch.setattr(app_module, "_get_classifier", lambda *_args: pytest.fail("must use snapshot"))
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/pools/provisioner/worker-type")

    assert b"saved detail" in response.data
    assert b"data from test" in response.data
    assert b'<link rel="stylesheet" href="/static/pool-dashboard.css"></head>' in response.data
    assert b"obsolete palette" not in response.data
    assert b'href="/admin">Admin</a>' not in response.data
    assert response.headers["X-Pool-Classifier-Snapshot-Source"] == "2026-07-31T12:00:00+00:00"


def test_pool_snapshot_navigation_uses_current_iap_admin_hint(monkeypatch):
    pool = Pool("display", "provisioner", "worker-type", "*/15 * * * *")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: pool)
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": "2026-07-31T12:00:00+00:00",
            "generated_at": "2026-07-31T12:01:00+00:00",
            "payload": {
                "detail_html": (
                    '<html><body><header class="site-header"><a href="/old">old menu</a></header>'
                    'saved detail</body></html>'
                ),
            },
        },
    )
    monkeypatch.setattr(app_module, "_get_classifier", lambda *_args: pytest.fail("must use snapshot"))
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get(
            "/pools/provisioner/worker-type",
            headers={"X-Goog-Authenticated-User-Email": "accounts.google.com:aerickson@mozilla.com"},
        )

    assert b'aria-label="Global navigation"' in response.data
    assert b'href="/admin">Admin</a>' in response.data
    assert b'href="/old"' not in response.data


def test_pool_snapshot_adds_debug_identity_at_response_time(monkeypatch):
    pool = Pool("display", "provisioner", "worker-type", "*/15 * * * *")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: pool)
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": "2026-07-31T12:00:00+00:00",
            "generated_at": "2026-07-31T12:01:00+00:00",
            "payload": {"detail_html": "<html><head></head><body>saved detail</body></html>"},
        },
    )
    app = create_app()
    app.debug = True

    response = app.test_client().get("/pools/provisioner/worker-type", environ_overrides={"SERVER_PORT": "8181"})

    assert response.status_code == 200
    assert b"saved detail" in response.data
    assert b"debug-instance-identity" in response.data
    assert b"DEBUG 8181" in response.data


def test_standard_utilization_summary_uses_snapshot(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": datetime.now(timezone.utc).isoformat(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "payload": {
                "utilization_summary": {
                    "api_version": 1,
                    "data_through": API_START.isoformat(),
                    "windows": {"1h": {"status": "ok"}, "24h": {"status": "ok"}},
                },
            },
        },
    )
    client = _api_client(monkeypatch, storage)

    response = client.get(f"{SUMMARY_PATH}?windows=1h")

    assert response.status_code == 200
    assert response.json["windows"] == {"1h": {"status": "ok"}}
    assert response.json["snapshot"]["stale"] is False


def test_default_lag_visualization_uses_snapshot(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    payload = {"api_version": 1, "buckets": [], "heatmap": [], "min_samples": 5}
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": datetime.now(timezone.utc).isoformat(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "payload": {"observed_start_lag_visualization_7d": payload},
        },
    )
    client = _api_client(monkeypatch, storage)

    response = client.get("/api/v1/pools/provisioner/worker-type/observed-start-lag/visualization")

    assert response.status_code == 200
    assert response.json["buckets"] == []
    assert response.json["snapshot"]["stale"] is False


def test_default_lag_visualization_falls_back_to_a_bounded_live_window(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    monkeypatch.setattr(app_module, "_read_dashboard_snapshot", lambda *_args: None)
    client = _api_client(monkeypatch, storage)

    response = client.get("/api/v1/pools/provisioner/worker-type/observed-start-lag/visualization")

    assert response.status_code == 200
    assert response.json["api_version"] == 1
    assert "snapshot" not in response.json


@pytest.mark.parametrize(
    ("days", "expected_days"),
    [(7, ["2026-07-25", "2026-07-26", "2026-07-27", "2026-07-28", "2026-07-29", "2026-07-30", "2026-07-31"]),
     (14, ["2026-07-18", "2026-07-19", "2026-07-20", "2026-07-21", "2026-07-22", "2026-07-23", "2026-07-24", "2026-07-25", "2026-07-26", "2026-07-27", "2026-07-28", "2026-07-29", "2026-07-30", "2026-07-31"])],
)
def test_job_sources_uses_snapshot_without_constructing_a_classifier(monkeypatch, days, expected_days):
    end = datetime(2026, 8, 1, tzinfo=timezone.utc)
    buckets = [
        {"day": f"2026-07-{day:02d}", "source": "decision", "tasks": day}
        for day in range(18, 32)
    ]
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": end.isoformat(),
            "generated_at": end.isoformat(),
            "payload": {"job_source_volume_14d": {
                "api_version": 1,
                "start_at": (end - timedelta(days=14)).isoformat(),
                "end_at": end.isoformat(),
                "days": 14,
                "buckets": buckets,
            }},
        },
    )
    monkeypatch.setattr(app_module, "_get_classifier", lambda *_args: pytest.fail("must use snapshot"))
    app = create_app()
    app.config["TESTING"] = True

    response = app.test_client().get(f"/api/v1/pools/provisioner/worker-type/job-sources?days={days}")

    assert response.status_code == 200
    assert response.json["days"] == days
    assert response.json["start_at"] == (end - timedelta(days=days)).isoformat()
    assert response.json["end_at"] == end.isoformat()
    assert [bucket["day"] for bucket in response.json["buckets"]] == expected_days
    assert response.json["snapshot"]["source_at"] == end.isoformat()


def test_job_sources_falls_back_to_live_query_without_snapshot(monkeypatch):
    buckets = [{"day": "2026-08-01", "source": "unknown", "tasks": 3}]
    storage = SimpleNamespace(get_job_source_volume=lambda *_args: buckets)
    monkeypatch.setattr(app_module, "_read_dashboard_snapshot", lambda *_args: None)
    monkeypatch.setattr(
        app_module, "_get_classifier", lambda *_args: SimpleNamespace(storage=storage),
    )
    app = create_app()
    app.config["TESTING"] = True

    response = app.test_client().get("/api/v1/pools/provisioner/worker-type/job-sources?days=14")

    assert response.status_code == 200
    assert response.json["buckets"] == buckets
    assert "snapshot" not in response.json


def test_api_v1_discovery_lists_versioned_endpoints():
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/api/v1")

    assert response.status_code == 200
    assert response.json["api_version"] == 1
    assert {endpoint["path"] for endpoint in response.json["endpoints"]} >= {
        "/api/v1/pools",
        "/api/v1/pools/{provisioner}/{worker_type}/summary",
        "/api/v1/overview/utilization",
    }


def test_pools_api_returns_enabled_and_disabled_pool_configuration(monkeypatch):
    enabled = Pool("enabled", "proj", "worker", "*/15 * * * *")
    disabled = Pool("disabled", "proj", "disabled-worker", "0 * * * *", enabled=False, reason="retired")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [enabled, disabled])
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/api/v1/pools")

    assert response.status_code == 200
    assert response.json == {
        "api_version": 1,
        "pools": [
            {
                "id": "enabled", "provisioner": "proj", "worker_type": "worker", "os": "linux",
                "enabled": True, "reason": None, "schedule": "*/15 * * * *", "availability_mode": "recent_contact",
            },
            {
                "id": "disabled", "provisioner": "proj", "worker_type": "disabled-worker", "os": "linux",
                "enabled": False, "reason": "retired", "schedule": "0 * * * *", "availability_mode": "recent_contact",
            },
        ],
    }


def test_index_shows_sortable_observed_start_lag_with_hover_details(monkeypatch):
    pool = Pool("display-only-id", "proj", "worker", "*/15 * * * *")
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [pool])
    monkeypatch.setattr(app_module, "pool_summaries_global", lambda *_args: {})
    monkeypatch.setattr(
        app_module,
        "observed_start_lag_summaries_global",
        lambda *_args: {"proj/worker": {"sample_count": 5, "p50_seconds": 38.0, "p95_seconds": 252.0,
                                         "peak_hour_start_at": "2026-09-24T12:00:00+00:00",
                                         "peak_hour_sample_count": 5, "peak_hour_p95_seconds": 720.0}},
    )
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/")

    html = response.text
    assert 'Start lag (7d p95)' in html
    assert 'data-lag-sort="7d">[overall]</button>' in html
    assert 'data-lag-sort="peak">[worst 1h]</button>' in html
    assert html.index('Live hosts</th>') < html.index('Utilization') < html.index('id="lag-header"')
    assert 'data-sort-value="252.0"' in html
    assert 'data-lag-peak="720.0"' in html
    assert 'overall p95: 4m 12s (5 starts)' in html
    assert 'worst 1h p95: 12m (5 starts)' in html
    assert 'scheduled hour: 2026-09-24T12:00:00+00:00' in html
    assert 'overall <span class="ok">4m 12s</span>' in html
    assert 'worst 1h <span class="ok">12m</span>' in html
    assert '<span class="ok">4m 12s</span>' in html
    assert "/api/v1/overview/utilization?windows=1h,24h" in html
    assert "async function loadOverviewUtilizationSummaries()" in html
    assert "void loadOverviewUtilizationSummaries();" in html
    assert "UTILIZATION_REQUEST_CONCURRENCY" not in html


def test_index_uses_overview_snapshot_without_global_aggregates(monkeypatch):
    pool = Pool("display-only-id", "proj", "worker", "*/15 * * * *")
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [pool])
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": datetime.now(timezone.utc).isoformat(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "payload": {
                "pool_summaries": {"proj/worker": {"workers": 7, "alerting": 0,
                                                    "critical_24h": 2, "high_24h": 3, "task_collection_started": None,
                                                    "oldest": None, "latest": None, "collection_latest": None,
                                                    "err_1h": 0, "ok_1h": 0, "err_24h": 0, "ok_24h": 0}},
                "lag_summaries": {},
            },
        },
    )
    monkeypatch.setattr(app_module, "pool_summaries_global", lambda *_args: pytest.fail("must use snapshot"))
    monkeypatch.setattr(app_module, "observed_start_lag_summaries_global", lambda *_args: pytest.fail("must use snapshot"))
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/")

    assert response.status_code == 200
    assert b"data from" in response.data
    assert b"Priority (24h)" in response.data
    assert b"Task success %" in response.data
    assert b"Err/Host" not in response.data
    assert b"2 critical" in response.data
    assert b"3 high" in response.data
    assert b"?failures_window=24h#s-recent-failures" in response.data


def test_index_marks_only_failed_pool_utilization_stale(monkeypatch):
    pools = [
        Pool("working", "proj", "working", "*/15 * * * *"),
        Pool("failed", "proj", "failed", "*/15 * * * *"),
    ]
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: pools)
    monkeypatch.setattr(
        app_module, "_read_dashboard_snapshot",
        lambda *_args: {
            "source_at": datetime.now(timezone.utc).isoformat(),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "payload": {
                "pool_summaries": {}, "lag_summaries": {},
                "pool_scan_statuses": {"proj/working": "ok", "proj/failed": "error"},
            },
        },
    )
    app = create_app()
    app.config["TESTING"] = True

    response = app.test_client().get("/")

    assert response.status_code == 200
    working = response.text.split('data-worker-type="working"', 1)[1].split("</td>", 1)[0]
    failed = response.text.split('data-worker-type="failed"', 1)[1].split("</td>", 1)[0]
    assert 'title="stale data" aria-label="stale data" hidden' in working
    assert 'title="stale data" aria-label="stale data">' in failed


def test_index_hides_lag_p95_below_minimum_sample_count(monkeypatch):
    pool = Pool("display-only-id", "proj", "worker", "*/15 * * * *")
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [pool])
    monkeypatch.setattr(app_module, "pool_summaries_global", lambda *_args: {})
    monkeypatch.setattr(
        app_module,
        "observed_start_lag_summaries_global",
        lambda *_args: {"proj/worker": {"sample_count": 2, "p50_seconds": 38.0, "p95_seconds": 252.0}},
    )
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/")

    assert 'overall <span class="no-data">—</span>' in response.text
    assert 'worst 1h <span class="no-data">—</span>' in response.text
    assert 'overall p95 unavailable: 2 starts (minimum 5)' in response.text
    assert 'data-sort-value="252.0"' not in response.text


def test_index_caches_global_aggregates_for_a_short_ttl(monkeypatch):
    pool = Pool("display-only-id", "proj", "worker", "*/15 * * * *")
    calls = {"summary": 0, "lag": 0}
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setenv("OVERVIEW_CACHE_TTL_SECONDS", "30")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [pool])

    def summaries(*_args):
        calls["summary"] += 1
        return {}

    def lag_summaries(*_args):
        calls["lag"] += 1
        return {}

    app_module._reset_overview_cache()
    monkeypatch.setattr(app_module, "pool_summaries_global", summaries)
    monkeypatch.setattr(app_module, "observed_start_lag_summaries_global", lag_summaries)
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        assert client.get("/").status_code == 200
        assert client.get("/").status_code == 200

    assert calls == {"summary": 1, "lag": 1}


def test_utilization_summary_cache_scopes_entries_by_pool_and_window_set(monkeypatch):
    calls = []

    class Storage:
        def get_utilization_summary(self, windows):
            calls.append(windows)
            return {"windows": {name: {"status": "ok"} for name in windows}}

    classifiers = {
        ("provisioner", "worker-type"): SimpleNamespace(storage=Storage(), availability_mode="recent_contact"),
        ("provisioner", "other-worker"): SimpleNamespace(storage=Storage(), availability_mode="recent_contact"),
    }
    monkeypatch.setattr(app_module, "_get_classifier", lambda provisioner, worker_type: classifiers.get((provisioner, worker_type)))
    monkeypatch.setenv("OVERVIEW_CACHE_TTL_SECONDS", "30")
    app_module._reset_overview_cache()
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        assert client.get(f"{SUMMARY_PATH}?windows=1h").status_code == 200
        assert client.get(f"{SUMMARY_PATH}?windows=1h").status_code == 200
        assert client.get(f"{SUMMARY_PATH}?windows=24h").status_code == 200
        assert client.get("/api/v1/pools/provisioner/other-worker/utilization/summary?windows=1h").status_code == 200

    assert calls == [{"1h": 3600}, {"24h": 86400}, {"1h": 3600}]


def test_overview_utilization_batch_returns_enabled_pools_and_caches_result(monkeypatch):
    calls = []

    class Storage:
        def get_utilization_summary(self, windows):
            calls.append(windows)
            return {
                "data_through": datetime.now(timezone.utc).isoformat(),
                "windows": {
                    name: {"utilization": {"utilization_pct": 25.0 if name == "1h" else 50.0}}
                    for name in windows
                },
            }

    enabled = Pool("enabled", "proj", "worker", "*/15 * * * *")
    other_enabled = Pool("other-enabled", "proj", "other-worker", "*/15 * * * *", availability_mode="listed")
    disabled = Pool("disabled", "proj", "disabled-worker", "*/15 * * * *", enabled=False)
    classifiers = {
        ("proj", "worker"): SimpleNamespace(storage=Storage(), availability_mode="recent_contact"),
        ("proj", "other-worker"): SimpleNamespace(storage=Storage(), availability_mode="listed"),
    }
    monkeypatch.setenv("OVERVIEW_CACHE_TTL_SECONDS", "30")
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [enabled, other_enabled, disabled])
    monkeypatch.setattr(app_module, "_get_classifier", lambda provisioner, worker_type: classifiers.get((provisioner, worker_type)))
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        first = client.get("/api/v1/overview/utilization?windows=1h,24h")
        second = client.get("/api/v1/overview/utilization?windows=1h,24h")

    assert first.status_code == 200
    assert first.json["api_version"] == 1
    assert first.json["windows"] == ["1h", "24h"]
    assert set(first.json["pools"]) == {"proj/worker", "proj/other-worker"}
    assert first.json["pools"]["proj/other-worker"]["availability_mode"] == "listed"
    assert first.json["pools"]["proj/worker"]["freshness"]["stale"] is False
    assert second.json == first.json
    assert calls == [{"1h": 3600, "24h": 86400}, {"1h": 3600, "24h": 86400}]


def test_overview_utilization_batch_caps_cold_database_workers(monkeypatch):
    worker_limits = []

    class RecordingExecutor:
        def __init__(self, max_workers):
            worker_limits.append(max_workers)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def map(self, function, values):
            return map(function, values)

    class Storage:
        def get_utilization_summary(self, windows):
            return {"windows": {name: {"status": "ok"} for name in windows}}

    pools = [Pool(f"pool-{index}", "proj", f"worker-{index}", "*/15 * * * *") for index in range(7)]
    classifiers = {
        (pool.provisioner, pool.worker_type): SimpleNamespace(storage=Storage(), availability_mode="recent_contact")
        for pool in pools
    }
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: pools)
    monkeypatch.setattr(app_module, "_get_classifier", lambda provisioner, worker_type: classifiers[(provisioner, worker_type)])
    monkeypatch.setattr(app_module, "ThreadPoolExecutor", RecordingExecutor)
    monkeypatch.setenv("OVERVIEW_UTILIZATION_CONCURRENCY", "6")
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/api/v1/overview/utilization?windows=1h,24h")

    assert response.status_code == 200
    assert worker_limits == [6]


def test_overview_utilization_marks_old_pool_data_stale(monkeypatch):
    pool = Pool("display", "proj", "worker", "*/15 * * * *")
    storage = SimpleNamespace(get_utilization_summary=lambda _windows: {
        "data_through": "2026-09-05T06:07:00+00:00",
        "windows": {"24h": {"utilization": {"utilization_pct": 0.0}}},
    })
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [pool])
    monkeypatch.setattr(
        app_module, "_get_classifier",
        lambda *_args: SimpleNamespace(storage=storage, availability_mode="recent_contact"),
    )
    app = create_app()
    app.config["TESTING"] = True

    response = app.test_client().get("/api/v1/overview/utilization?windows=24h")

    assert response.status_code == 200
    assert response.json["pools"]["proj/worker"]["freshness"]["stale"] is True
    assert "summary?.freshness?.stale === true" in app.test_client().get("/").text


@pytest.mark.parametrize(
    ("seconds", "expected_class"),
    [
        (2 * 60 * 60 - 1, "ok"),
        (2 * 60 * 60, "lag-yellow"),
        (4 * 60 * 60, "warn"),
        (12 * 60 * 60, "bad"),
    ],
)
def test_overview_lag_color_bands(seconds, expected_class):
    assert app_module._lag_color_class(seconds) == expected_class


def test_pool_summary_api_returns_metrics_coverage_and_freshness(monkeypatch):
    pool = Pool("pool", "proj", "worker", "*/15 * * * *", availability_mode="listed")
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda p, w: pool if (p, w) == ("proj", "worker") else None)
    monkeypatch.setattr(
        app_module,
        "pool_summaries_global",
        lambda *_args: {
            "proj/worker": {
                "workers": 4, "alerting": 1, "task_runs": 12, "successes": 9, "errors": 3,
                "ok_1h": 3, "err_1h": 1, "ok_24h": 9, "err_24h": 3,
                "task_collection_started": "2026-07-20T00:00:00+00:00",
                "collection_latest": "2026-07-21T11:00:00+00:00",
                "availability_collection_started": "2026-07-20T00:00:00+00:00",
                "availability_collection_latest": "2026-07-21T11:15:00+00:00",
            },
        },
    )
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/api/v1/pools/proj/worker/summary")

    assert response.status_code == 200
    assert response.json["api_version"] == 1
    assert response.json["pool"]["availability_mode"] == "listed"
    assert response.json["metrics"] == {
        "workers": 4, "alerting_workers": 1, "task_runs": 12, "successes": 9, "errors": 3,
        "summary_window": "24h",
        "success_rate_pct": 75.0,
        "windows": {
            "1h": {"successes": 3, "errors": 1, "success_rate_pct": 75.0},
            "24h": {"successes": 9, "errors": 3, "success_rate_pct": 75.0},
        },
    }
    assert response.json["coverage"]["task_runs"]["through"] == "2026-07-21T11:00:00+00:00"
    assert response.json["freshness"]["collected_at"] == "2026-07-21T11:15:00+00:00"


def test_pool_summary_api_returns_404_for_unknown_pool(monkeypatch):
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: None)
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/api/v1/pools/no/such/summary")

    assert response.status_code == 404
    assert response.json == {"error": {"code": "not_found", "message": "pool not found"}}


def test_pool_discovery_page_and_refetch(monkeypatch):
    calls = []
    def fake_discover(force=False):
        calls.append(force)
        return {"fetched_at": "2026-07-30T00:00:00+00:00", "rows": [
            {"provisioner": "releng-hardware", "worker_type": "new-pool", "status": "uncovered", "reason": ""},
        ]}
    monkeypatch.setattr(app_module.discovery, "discover", fake_discover)
    app = create_app(); app.config["TESTING"] = True
    with app.test_client() as client:
        page = client.get("/pool-discovery").data
        assert b"Pool Discovery" in page
        assert b"new-pool" in page
        assert b"Copy YAML" in page
        assert b"data-worker-type=\"new-pool\"" in page
        response = client.post("/pool-discovery/refetch")
    assert response.status_code == 200
    assert calls == [False, True]


def test_pool_discovery_inherits_local_instance_background(monkeypatch):
    monkeypatch.setenv("PC_INSTANCE_IDENTITY", "1")
    monkeypatch.setenv("PC_INSTANCE_COLOR", "#123abc")
    monkeypatch.setattr(
        app_module.discovery,
        "discover",
        lambda force=False: {"fetched_at": "2026-07-30T00:00:00+00:00", "rows": []},
    )
    app = create_app()

    response = app.test_client().get("/pool-discovery")

    assert response.status_code == 200
    assert b"debug-instance-identity" in response.data
    assert b"linear-gradient(#123abc20, #123abc20)" in response.data


def test_failures_api_groups_terminal_failure_categories(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    storage.record_task_result(
        "failed-task", "worker-1", 0, "failed", "device_error", None,
        API_START.isoformat(), (API_START + timedelta(minutes=10)).isoformat(), (API_START + timedelta(minutes=10)).isoformat(),
    )
    storage.record_task_result(
        "unknown-task", "worker-2", 0, "exception", None, None,
        API_START.isoformat(), (API_START + timedelta(minutes=20)).isoformat(), (API_START + timedelta(minutes=20)).isoformat(),
    )
    storage.commit()
    client = _api_client(monkeypatch, storage)

    response = client.get(
        FAILURES_PATH,
        query_string={"start": API_START.isoformat(), "end": (API_START + timedelta(hours=1)).isoformat()},
    )

    assert response.status_code == 200
    assert response.json["failures"] == [{"category": "device_error", "count": 1}, {"category": "unclassified", "count": 1}]
    filtered = client.get(
        FAILURES_PATH,
        query_string={"start": API_START.isoformat(), "end": (API_START + timedelta(hours=1)).isoformat(), "category": "device_error"},
    )
    assert filtered.json["failures"] == [{"category": "device_error", "count": 1}]


def test_workers_api_filters_and_paginates(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    for worker_id, category, quarantined in (("alert-worker", "device_error", True), ("normal-worker", "network", False)):
        storage.upsert_worker(worker_id, "group")
        storage.record_task_result(
            f"task-{worker_id}", worker_id, 0, "failed", category, None,
            API_START.isoformat(), (API_START + timedelta(minutes=10)).isoformat(), (API_START + timedelta(minutes=10)).isoformat(),
        )
        storage.increment_failure(worker_id, API_START.isoformat(), category)
        if worker_id == "alert-worker":
            storage.increment_failure(worker_id, API_START.isoformat(), category)
            storage.increment_failure(worker_id, API_START.isoformat(), category)
        storage.upsert_worker_availability_state(
            worker_id, "group", True, quarantined, API_START.isoformat(), None, "test",
            API_START.isoformat(), API_START.isoformat(),
        )
    storage.commit()
    client = _api_client(monkeypatch, storage)
    params = {"start": API_START.isoformat(), "end": (API_START + timedelta(hours=1)).isoformat(), "limit": "1"}

    first = client.get(WORKERS_PATH, query_string=params)
    assert first.status_code == 200
    assert first.json["workers"][0]["worker_id"] == "alert-worker"
    assert first.json["workers"][0]["alerting"] is True
    assert first.json["workers"][0]["top_category"] == "device_error"
    cursor = first.json["pagination"]["next_cursor"]
    assert cursor
    second = client.get(WORKERS_PATH, query_string={**params, "cursor": cursor})
    assert [worker["worker_id"] for worker in second.json["workers"]] == ["normal-worker"]
    filtered = client.get(WORKERS_PATH, query_string={**params, "quarantined": "true"})
    assert [worker["worker_id"] for worker in filtered.json["workers"]] == ["alert-worker"]


def test_patterns_api_exposes_enabled_and_disabled_registry_entries(monkeypatch):
    monkeypatch.setattr(
        app_module.patterns_registry,
        "_patterns",
        [
            SimpleNamespace(name="enabled", severity="high", tags=["android"], description="test", enabled=True),
            SimpleNamespace(name="disabled", severity="low", tags=[], description="", enabled=False),
        ],
    )
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/api/v1/patterns")

    assert response.status_code == 200
    assert response.json == {
        "api_version": 1,
        "patterns": [
            {"name": "enabled", "severity": "high", "tags": ["android"], "description": "test", "enabled": True},
            {"name": "disabled", "severity": "low", "tags": [], "description": "", "enabled": False},
        ],
    }


def test_patterns_page_uses_shared_sorting_with_severity_as_its_default(monkeypatch):
    monkeypatch.setattr(
        app_module.patterns_registry,
        "_patterns",
        [
            SimpleNamespace(name="critical", severity="critical", regex="critical", tags=[], description="", enabled=True),
            SimpleNamespace(name="high", severity="high", regex="high", tags=["android"], description="", enabled=False),
        ],
    )
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/patterns")

    assert response.status_code == 200
    assert b'<th data-default-direction="asc">Severity</th>' in response.data
    assert b'<th class="hits" data-default-direction="desc">Hits (24h)</th>' in response.data
    assert b'data-sort-value="0"' in response.data
    assert b'data-sort-value="1"' in response.data
    assert b'data-sort-index="0"' in response.data
    assert b"initSortableTable(table, {numericColumns: [0, 3], initialColumn: 0, initialDirection: 'asc'})" in response.data


def test_patterns_page_shows_global_unclassified_failure_count(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://example.invalid/pool-classifier")
    monkeypatch.setattr(
        app_module,
        "count_category_hits_global",
        lambda dsn, since: {"adb_no_ack": 3, "unclassified": 2},
    )
    monkeypatch.setattr(
        app_module,
        "unclassified_pool_counts_global",
        lambda dsn, since: [
            {"pool_id": "provisioner/worker-type", "count": 2},
            {"pool_id": "other/worker", "count": 1},
        ],
    )
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/patterns")

    assert response.status_code == 200
    assert b"Unclassified failures (24h): 2" in response.data
    assert b"fallback when no enabled pattern matches a failed task" in response.data
    assert b"Most unclassified runs by pool:" in response.data
    assert b'href="/pools/provisioner/worker-type/unclassified"' in response.data
    assert b'href="/pools/other/worker/unclassified"' in response.data


def test_unclassified_api_lists_runs_and_saved_logs(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    storage.record_task_result(
        "saved-task", "worker-1", 4, "failed", "unclassified", "worker crash",
        API_START.isoformat(), (API_START + timedelta(minutes=10)).isoformat(), (API_START + timedelta(minutes=10)).isoformat(),
    )
    storage.save_unclassified_log("saved-task", 4, "worker-1", "captured log")
    storage.record_task_result(
        "missing-task", "worker-2", 5, "exception", "unclassified", None,
        API_START.isoformat(), (API_START + timedelta(minutes=20)).isoformat(), (API_START + timedelta(minutes=20)).isoformat(),
    )
    storage.commit()
    client = _api_client(monkeypatch, storage)

    response = client.get(
        "/api/v1/pools/provisioner/worker-type/unclassified",
        query_string={"start": API_START.isoformat(), "end": (API_START + timedelta(hours=1)).isoformat()},
    )

    assert response.status_code == 200
    assert [task["task_id"] for task in response.json["tasks"]] == ["missing-task", "saved-task"]
    assert response.json["tasks"][0]["has_saved_log"] is False
    assert response.json["tasks"][0]["log_url"] is None
    assert response.json["tasks"][1]["has_saved_log"] is True
    assert response.json["tasks"][1]["log_url"] == "/pools/provisioner/worker-type/unclassified/saved-task.log"


def test_unclassified_page_renders_saved_log_state(monkeypatch, tmp_path):
    storage = _api_storage(tmp_path)
    storage.record_task_result(
        "task-1", "worker-1", 1, "failed", "unclassified", None,
        API_START.isoformat(), API_START.isoformat(), API_START.isoformat(),
    )
    storage.commit()
    monkeypatch.setattr(
        app_module.registry,
        "get_pool",
        lambda provisioner, worker_type: SimpleNamespace(enabled=True) if (provisioner, worker_type) == ("provisioner", "worker-type") else None,
    )
    client = _api_client(monkeypatch, storage)

    response = client.get(
        "/pools/provisioner/worker-type/unclassified",
        query_string={"start": API_START.isoformat(), "end": (API_START + timedelta(hours=1)).isoformat()},
    )

    assert response.status_code == 200
    assert b"Unclassified task runs" in response.data
    assert b"task-1" in response.data
    assert b"Not captured" in response.data


@pytest.mark.parametrize(
    ("path", "query", "message"),
    [
        (FAILURES_PATH, {}, "start and end must be provided together"),
        (WORKERS_PATH, {"limit": "0"}, "limit must be between 1 and 200"),
        (WORKERS_PATH, {"cursor": "not-a-cursor"}, "cursor is invalid"),
    ],
)
def test_new_api_endpoints_reject_invalid_parameters(monkeypatch, tmp_path, path, query, message):
    client = _api_client(monkeypatch, _api_storage(tmp_path))
    response = client.get(path, query_string=query)
    assert response.status_code == 400
    assert response.json == {"error": {"code": "invalid_parameter", "message": message}}


def test_classify_all_logs_summary_counts(monkeypatch, caplog):
    pool_ok = SimpleNamespace(provisioner="proj", worker_type="ok")
    pool_busy = SimpleNamespace(provisioner="proj", worker_type="busy")

    class OkClassifier:
        def classify_cycle(self):
            return {"scanned": 1, "new_terminal": 3, "category_counts": {"unclassified": 2}}

    def fake_get_classifier(provisioner, worker_type, role="web"):
        if worker_type == "ok":
            return OkClassifier()
        raise app_module.ClassifyLockBusy("busy")

    monkeypatch.delenv("CLASSIFY_OIDC_AUDIENCE", raising=False)
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: [pool_ok, pool_busy])
    monkeypatch.setattr(app_module, "_get_classifier", fake_get_classifier)

    app = create_app()
    app.config["TESTING"] = True

    with caplog.at_level(logging.INFO, logger="worker_health.pool_classifier_web.app"):
        with app.test_client() as client:
            response = client.post("/classify-all")

    assert response.status_code == 200
    assert response.json["status_counts"] == {"busy": 1, "ok": 1}
    assert response.json["new_terminal"] == 3
    assert response.json["unclassified"] == 2
    assert "classify-all summary: pools=2 ok=1 busy=1 error=0 not_found=0 new_terminal=3 unclassified=2" in caplog.text


def test_classify_all_warns_on_partial_failure(monkeypatch, caplog):
    pool_ok = SimpleNamespace(provisioner="proj", worker_type="ok")
    pool_error = SimpleNamespace(provisioner="proj", worker_type="error")

    class OkClassifier:
        def classify_cycle(self):
            return {"scanned": 1, "new_terminal": 4, "category_counts": {"unclassified": 1}}

    class ErrorClassifier:
        def classify_cycle(self):
            raise RuntimeError("db unavailable")

    def fake_get_classifier(provisioner, worker_type, role="web"):
        return OkClassifier() if worker_type == "ok" else ErrorClassifier()

    monkeypatch.delenv("CLASSIFY_OIDC_AUDIENCE", raising=False)
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: [pool_ok, pool_error])
    monkeypatch.setattr(app_module, "_get_classifier", fake_get_classifier)

    app = create_app()
    app.config["TESTING"] = True

    with caplog.at_level(logging.WARNING, logger="worker_health.pool_classifier_web.app"):
        with app.test_client() as client:
            response = client.post("/classify-all")

    assert response.status_code == 200
    assert response.json["status_counts"] == {"error": 1, "ok": 1}
    assert response.json["new_terminal"] == 4
    assert response.json["unclassified"] == 1
    assert "classify-all summary: pools=2 ok=1 busy=0 error=1 not_found=0 new_terminal=4 unclassified=1" in caplog.text


def test_pool_snapshot_step_logs_memory_on_failure(monkeypatch, caplog):
    monkeypatch.setattr(app_module, "process_memory_bytes", lambda: {"rss_bytes": 100})
    monkeypatch.setattr(app_module, "current_container_memory_bytes", lambda: 200)

    def fail():
        raise RuntimeError("snapshot query failed")

    with caplog.at_level(logging.INFO, logger="worker_health.pool_classifier_web.app"):
        with pytest.raises(RuntimeError, match="snapshot query failed"):
            app_module._measure_pool_snapshot_step("proj/worker", "utilization_summary", fail)

    starts = [record for record in caplog.records if "pool snapshot step start:" in record.message]
    ends = [record for record in caplog.records if "pool snapshot step memory:" in record.message]
    assert len(starts) == len(ends) == 1
    assert starts[0].created <= ends[0].created
    assert "pool=proj/worker step=utilization_summary rss_bytes=100 container_bytes=200" in starts[0].message
    assert "status=error" in ends[0].message
    assert "duration_seconds" in ends[0].message


def test_classify_all_persists_total_and_per_pool_timings(monkeypatch, caplog):
    pool = SimpleNamespace(provisioner="proj", worker_type="timed", enabled=True)
    writes = []

    class Storage:
        def get_utilization_summary(self, _windows):
            return {"data_through": "2026-08-17T00:00:00+00:00"}

        def get_utilization(self, *_args):
            return {}

        def get_observed_start_lag_visualization(self, *_args):
            return {}

        def get_job_source_volume(self, *_args):
            return []

    class Classifier:
        storage = Storage()
        availability_mode = "recent_contact"

        def classify_cycle(self):
            return {
                "scanned": 1,
                "total_workers": 7,
                "memory_phases": {"worker_poll": {"workers": 7, "peak_rss_bytes": 100}},
            }

        def render_html(self, **_kwargs):
            return "<html></html>"

    monkeypatch.delenv("CLASSIFY_OIDC_AUDIENCE", raising=False)
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: [pool])
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: [pool])
    monkeypatch.setattr(app_module, "_get_classifier", lambda *_args, **_kwargs: Classifier())
    monkeypatch.setattr(app_module, "_global_pool_summaries", lambda *_args: {})
    monkeypatch.setattr(app_module, "_global_observed_start_lag_summaries", lambda *_args: {})
    monkeypatch.setattr(app_module, "_overview_utilization_summaries", lambda *_args: {})
    monkeypatch.setattr(
        app_module,
        "team_activity_summary",
        lambda *_args: {
            "data_start": "2026-08-01T00:00:00+00:00",
            "data_through": "2026-08-17T00:00:00+00:00",
            "windows": {
                name: {"task_runs": 1, "machine_seconds": 3600, "coverage_pct": 100}
                for name in app_module.TEAM_ACTIVITY_WINDOWS
            },
        },
    )
    monkeypatch.setattr(app_module, "write_snapshot", lambda *args, **kwargs: writes.append((args, kwargs)))

    app = create_app()
    app.config["TESTING"] = True
    with caplog.at_level(logging.INFO, logger="worker_health.pool_classifier_web.app"):
        response = app.test_client().post("/classify-all")

    assert response.status_code == 200
    overview_payload = next(args[2] for args, _kwargs in writes if args[1] == app_module.OVERVIEW_SCOPE)
    assert overview_payload["classify_all_duration_seconds"] >= 0
    assert overview_payload["classify_all_started_at"]
    assert overview_payload["classify_all_completed_at"]
    activity = overview_payload["fleet_activity"]
    assert activity["version"] == app_module.FLEET_ACTIVITY_SNAPSHOT_VERSION
    assert activity["source_at"]
    assert activity["generated_at"]
    assert set(activity["reporting_windows"]) == set(app_module.TEAM_ACTIVITY_WINDOWS)
    assert activity["summary"]["windows"]["30 days"] == {
        "task_runs": 1, "machine_seconds": 3600, "coverage_pct": 100,
    }
    pool_timing = overview_payload["pool_timings"]["proj/timed"]
    assert pool_timing["duration_seconds"] >= 0
    assert pool_timing["total_workers"] == 7
    assert pool_timing["memory_phases"]["worker_poll"]["peak_rss_bytes"] == 100
    assert pool_timing["started_at"]
    assert pool_timing["completed_at"]
    pool_payload = next(args[2] for args, _kwargs in writes if args[1] == app_module.POOL_SCOPE)
    job_sources = pool_payload["job_source_volume_14d"]
    assert job_sources["api_version"] == 1
    assert job_sources["days"] == 14
    assert job_sources["buckets"] == []
    assert datetime.fromisoformat(job_sources["end_at"]) - datetime.fromisoformat(job_sources["start_at"]) == timedelta(days=14)
    for step in (
        "utilization_summary", "utilization_timeline_24h", "observed_start_lag_7d",
        "job_source_volume_14d", "detail_html", "write_snapshot",
    ):
        assert f"pool snapshot step start: pool=proj/timed step={step}" in caplog.text
        assert f"pool snapshot step memory: pool=proj/timed step={step} status=ok" in caplog.text


def test_classify_all_publishes_partial_overview_with_pool_status(monkeypatch):
    pools = [
        SimpleNamespace(provisioner="proj", worker_type="ok", enabled=True),
        SimpleNamespace(provisioner="proj", worker_type="failed", enabled=True),
    ]
    writes = []

    class Classifier:
        def __init__(self, worker_type):
            self.worker_type = worker_type
            self.storage = SimpleNamespace(
                get_utilization_summary=lambda _windows: {},
                get_observed_start_lag_visualization=lambda *_args: {},
                get_job_source_volume=lambda *_args: [],
            )
            self.availability_mode = "recent_contact"

        def classify_cycle(self):
            if self.worker_type == "failed":
                raise EOFError("truncated log")
            return {"scanned": 1, "total_workers": 1, "new_terminal": 0, "category_counts": {}}

        def render_html(self, **_kwargs):
            return "<html></html>"

    monkeypatch.delenv("CLASSIFY_OIDC_AUDIENCE", raising=False)
    monkeypatch.setenv("DATABASE_URL", "postgresql://example")
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: pools)
    monkeypatch.setattr(app_module.registry, "all_pools_including_disabled", lambda: pools)
    monkeypatch.setattr(app_module, "_get_classifier", lambda _provisioner, worker_type, **_kwargs: Classifier(worker_type))
    monkeypatch.setattr(app_module, "_global_pool_summaries", lambda *_args: {})
    monkeypatch.setattr(app_module, "_global_observed_start_lag_summaries", lambda *_args: {})
    monkeypatch.setattr(
        app_module, "_overview_utilization_summaries",
        lambda *_args: {"proj/ok": {"windows": {}}, "proj/failed": {"windows": {}}},
    )
    monkeypatch.setattr(app_module, "team_activity_summary", lambda *_args: {})
    monkeypatch.setattr(app_module, "write_snapshot", lambda *args, **_kwargs: writes.append(args))

    app = create_app()
    app.config["TESTING"] = True
    response = app.test_client().post("/classify-all")

    assert response.status_code == 200
    assert response.json["status_counts"] == {"ok": 1, "error": 1}
    overview = next(args[2] for args in writes if args[1] == app_module.OVERVIEW_SCOPE)
    assert overview["scan_status_counts"] == {"ok": 1, "error": 1}
    assert overview["pool_scan_statuses"] == {"proj/ok": "ok", "proj/failed": "error"}
    assert set(overview["utilization_summaries"]) == {"proj/ok", "proj/failed"}


def test_classify_all_orders_pools_by_prior_workers_per_second(monkeypatch):
    pools = [
        SimpleNamespace(provisioner="proj", worker_type="slow"),
        SimpleNamespace(provisioner="proj", worker_type="fast"),
        SimpleNamespace(provisioner="proj", worker_type="unknown"),
    ]
    classified = []

    class Classifier:
        def __init__(self, worker_type):
            self.worker_type = worker_type

        def classify_cycle(self):
            classified.append(self.worker_type)
            return {"scanned": 1, "total_workers": 1}

    monkeypatch.delenv("CLASSIFY_OIDC_AUDIENCE", raising=False)
    monkeypatch.setattr(app_module.registry, "all_pools", lambda: pools)
    monkeypatch.setattr(
        app_module,
        "_read_dashboard_snapshot",
        lambda *_args: {
            "payload": {
                "pool_timings": {
                    "proj/slow": {"total_workers": 20, "duration_seconds": 20},
                    "proj/fast": {"total_workers": 10, "duration_seconds": 2},
                },
            },
        },
    )
    monkeypatch.setattr(
        app_module,
        "_get_classifier",
        lambda _provisioner, worker_type, **_kwargs: Classifier(worker_type),
    )

    app = create_app()
    app.config["TESTING"] = True
    response = app.test_client().post("/classify-all")

    assert response.status_code == 200
    assert classified == ["fast", "slow", "unknown"]


def test_classify_all_uses_stable_order_when_prior_timing_is_invalid(monkeypatch):
    pools = [
        SimpleNamespace(provisioner="proj", worker_type="zeta"),
        SimpleNamespace(provisioner="proj", worker_type="alpha"),
    ]

    ordered = app_module._classify_all_pool_order(
        pools,
        {"payload": {"pool_timings": {"proj/zeta": {"total_workers": "2", "duration_seconds": 1}}}},
    )

    assert [pool.worker_type for pool in ordered] == ["alpha", "zeta"]


def test_utilization_api_filters_range_and_buckets(monkeypatch, tmp_path):
    client = _api_client(monkeypatch, _api_storage(tmp_path))
    response = client.get(
        API_PATH,
        query_string={
            "start": API_START.isoformat(),
            "end": (API_START + timedelta(hours=1)).isoformat(),
            "bucket_seconds": "1800",
        },
    )

    assert response.status_code == 200
    assert response.json["api_version"] == 1
    assert response.json["availability_mode"] == "recent_contact"
    assert response.json["pool_id"] == "provisioner/worker-type"
    assert response.json["start_at"] == API_START.isoformat()
    assert response.json["end_at"] == (API_START + timedelta(hours=1)).isoformat()
    assert response.json["bucket_seconds"] == 1800
    assert response.json["collection_started"] == API_START.isoformat()
    assert response.json["coverage_pct"] == 100
    assert response.json["complete"] is True
    assert set(response.json) == {
        "api_version",
        "availability_mode",
        "pool_id",
        "start_at",
        "end_at",
        "bucket_seconds",
        "collection_started",
        "coverage_pct",
        "complete",
        "buckets",
    }
    assert len(response.json["buckets"]) == 2
    assert set(response.json["buckets"][0]) == {
        "start_at",
        "end_at",
        "coverage_pct",
        "complete",
        "status",
        "busy_worker_hours",
        "available_worker_hours",
        "worker_equivalents",
        "utilization_pct",
    }
    assert [bucket["busy_worker_hours"] for bucket in response.json["buckets"]] == [0.25, 0.25]
    assert [bucket["utilization_pct"] for bucket in response.json["buckets"]] == [50, 50]


@pytest.mark.parametrize(
    ("query", "message"),
    [
        ({}, "start is required"),
        ({"start": "not-a-date"}, "start must be an ISO 8601 timestamp"),
        ({"start": "2026-07-21T10:00:00"}, "start must include a timezone"),
        (
            {"start": "2026-07-21T11:00:00Z", "end": "2026-07-21T10:00:00Z", "bucket_seconds": "60"},
            "end must be after start",
        ),
        (
            {"start": "2026-07-21T10:00:00Z", "end": "2026-07-21T11:00:00Z"},
            "bucket_seconds is required",
        ),
        (
            {"start": "2026-07-21T10:00:00Z", "end": "2026-07-21T11:00:00Z", "bucket_seconds": "1.5"},
            "bucket_seconds must be an integer",
        ),
        (
            {"start": "2026-07-21T10:00:00Z", "end": "2026-07-21T11:00:00Z", "bucket_seconds": "0"},
            "bucket_seconds must be greater than zero",
        ),
        (
            {"start": "2026-07-21T10:00:00Z", "end": "2026-07-21T11:00:00Z", "bucket_seconds": "7776001"},
            "bucket_seconds must not exceed 7776000",
        ),
        (
            {"start": "2026-07-21T10:00:00Z", "end": "2026-07-21T11:00:00Z", "bucket_seconds": "1"},
            "bucket_seconds would produce more than 2000 buckets",
        ),
        (
            {"start": "2026-01-01T00:00:00Z", "end": "2026-04-02T00:00:00Z", "bucket_seconds": "86400"},
            "time range must not exceed 90 days",
        ),
    ],
)
def test_utilization_api_rejects_invalid_parameters(monkeypatch, tmp_path, query, message):
    client = _api_client(monkeypatch, _api_storage(tmp_path))
    response = client.get(API_PATH, query_string=query)

    assert response.status_code == 400
    assert response.json == {"error": {"code": "invalid_parameter", "message": message}}


def test_utilization_api_zero_availability(monkeypatch, tmp_path):
    client = _api_client(monkeypatch, _api_storage(tmp_path, available=False))
    response = client.get(
        API_PATH,
        query_string={
            "start": API_START.isoformat(),
            "end": (API_START + timedelta(hours=1)).isoformat(),
            "bucket_seconds": "3600",
        },
    )

    bucket = response.json["buckets"][0]
    assert bucket["status"] == "unavailable"
    assert bucket["available_worker_hours"] == 0
    assert bucket["utilization_pct"] is None


def test_utilization_api_partial_data(monkeypatch, tmp_path):
    client = _api_client(monkeypatch, _api_storage(tmp_path, coverage_minutes=30))
    response = client.get(
        API_PATH,
        query_string={
            "start": API_START.isoformat(),
            "end": (API_START + timedelta(hours=1)).isoformat(),
            "bucket_seconds": "3600",
        },
    )

    assert response.json["coverage_pct"] == 50
    assert response.json["complete"] is False
    bucket = response.json["buckets"][0]
    assert bucket["status"] == "partial"
    assert bucket["busy_worker_hours"] == 0.25
    assert bucket["available_worker_hours"] == 0.5
    assert bucket["worker_equivalents"] == 0.5
    assert bucket["utilization_pct"] == 50


def test_utilization_summary_uses_one_common_freshness_boundary(monkeypatch, tmp_path):
    client = _api_client(monkeypatch, _api_storage(tmp_path, coverage_minutes=60))
    response = client.get(SUMMARY_PATH)

    assert response.status_code == 200
    assert response.json["data_through"] == (API_START + timedelta(hours=1)).isoformat()
    assert response.json["availability_mode"] == "recent_contact"
    assert set(response.json["windows"]) == {"1h", "24h", "7d", "30d"}
    assert response.json["windows"]["1h"]["status"] == "ok"
    assert response.json["windows"]["1h"]["utilization"]["complete"] is True
    assert response.json["windows"]["24h"]["utilization"]["complete"] is False


def test_utilization_summary_accepts_a_bounded_window_subset(monkeypatch, tmp_path):
    client = _api_client(monkeypatch, _api_storage(tmp_path, coverage_minutes=60))

    response = client.get(SUMMARY_PATH, query_string={"windows": "24h,1h"})

    assert response.status_code == 200
    # The response keeps the stable canonical order rather than echoing input.
    assert list(response.json["windows"]) == ["1h", "24h"]


@pytest.mark.parametrize(
    ("windows", "message"),
    [
        ("", "windows must include at least one supported window"),
        ("1h,2h", "windows contains unsupported value: 2h"),
    ],
)
def test_utilization_summary_rejects_invalid_window_subset(monkeypatch, tmp_path, windows, message):
    client = _api_client(monkeypatch, _api_storage(tmp_path))

    response = client.get(SUMMARY_PATH, query_string={"windows": windows})

    assert response.status_code == 400
    assert response.json == {"error": {"code": "invalid_parameter", "message": message}}


def test_utilization_summary_collects_before_any_common_coverage(monkeypatch, tmp_path):
    storage = SqliteStorage("provisioner/worker-type", tmp_path)
    storage.init_schema()
    client = _api_client(monkeypatch, storage)

    response = client.get(SUMMARY_PATH)

    assert response.status_code == 200
    assert response.json["data_through"] is None
    assert response.json["windows"] == {}


def test_pool_utilization_guide_is_pool_aware(monkeypatch):
    pool = SimpleNamespace(provisioner="provisioner", worker_type="worker-type")
    monkeypatch.setattr(app_module.registry, "get_pool", lambda *_args: pool)
    app = create_app()
    app.config["TESTING"] = True

    with app.test_client() as client:
        response = client.get("/pools/provisioner/worker-type/utilization-api-guide")

    assert response.status_code == 200
    assert b"/api/v1/pools/provisioner/worker-type/utilization?start=" in response.data
    assert b"Copy curl" in response.data
    assert b"inclusive" in response.data
    assert b"90 days" in response.data


def test_utilization_api_unknown_pool_returns_404(monkeypatch, tmp_path):
    client = _api_client(monkeypatch, _api_storage(tmp_path))
    response = client.get(
        "/api/v1/pools/unknown/pool/utilization",
        query_string={
            "start": API_START.isoformat(),
            "end": (API_START + timedelta(hours=1)).isoformat(),
            "bucket_seconds": "3600",
        },
    )
    assert response.status_code == 404
    assert response.json == {"error": {"code": "not_found", "message": "pool not found"}}
