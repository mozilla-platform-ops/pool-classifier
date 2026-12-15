"""Pool failure classifier: monitors all workers in a TC pool and classifies task failures from logs."""

import collections
from contextlib import nullcontext
import gzip
from html import escape
import json
import logging
import os
import resource
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import batched, groupby
from threading import Event, Lock, Thread
import re
import signal
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from multiprocessing.pool import ThreadPool
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

import requests
import taskcluster

from worker_health.pool_classifier_web.patterns_registry import all_patterns, categories_by_severity, classify_patterns, severity_of
from worker_health.pool_classifier_web.job_families import task_job_metadata
from worker_health.pool_classifier_web.job_sources import JobSource, classify_job_source
from worker_health.pool_classifier_web.registry import AVAILABILITY_MODES
from worker_health.pool_classifier_web.storage import SqliteStorage
from worker_health.pool_classifier_web.task_run_evidence import QUEUE_STATES
from worker_health.utils import human_delta

TC_REQUEST_TIMEOUT = 30  # seconds; SDK has no built-in timeout
POOL_DASHBOARD_STYLES = Path(__file__).with_name("pool_classifier_web") / "static" / "pool-dashboard.css"
type TaskJobMetadata = tuple[JobSource, str | None, str | None, bool]


def current_rss_bytes() -> int | None:
    """Return current process RSS in bytes when the platform exposes it."""
    try:
        with open("/proc/self/statm", encoding="ascii") as statm:
            rss_pages = int(statm.read().split()[1])
        return rss_pages * os.sysconf("SC_PAGE_SIZE")
    except (FileNotFoundError, IndexError, OSError, ValueError):
        return None


def current_container_memory_bytes() -> int | None:
    """Return current cgroup memory usage when running in a container."""
    for path in ("/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory/memory.usage_in_bytes"):
        try:
            return int(Path(path).read_text(encoding="ascii").strip())
        except (FileNotFoundError, OSError, ValueError):
            continue
    return None


def process_memory_bytes() -> dict[str, int | None]:
    """Return current RSS and process-lifetime peak RSS in bytes."""
    rss_bytes = current_rss_bytes()
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    peak_rss_bytes = peak if sys.platform == "darwin" else peak * 1024
    return {"rss_bytes": rss_bytes, "peak_rss_bytes": peak_rss_bytes}


class PhaseMemorySampler:
    """Sample current RSS while one classify phase is running.

    ``ru_maxrss`` is a process-lifetime high-water mark, so it cannot identify
    which phase caused it.  This sampler reports phase-local RSS observations
    without adding work to the classification thread.
    """

    def __init__(
        self,
        read_rss: Callable[[], int | None] = current_rss_bytes,
        interval_seconds: float = 0.1,
        *,
        read_container_memory: Callable[[], int | None] = current_container_memory_bytes,
    ) -> None:
        self._read_rss = read_rss
        self._read_container_memory = read_container_memory
        self._interval_seconds = interval_seconds
        self._stop = Event()
        self._thread: Thread | None = None
        self._lock = Lock()
        self._start_rss_bytes: int | None = None
        self._end_rss_bytes: int | None = None
        self._max_rss_bytes: int | None = None
        self._start_container_bytes: int | None = None
        self._end_container_bytes: int | None = None
        self._max_container_bytes: int | None = None
        self._sample_count = 0

    def _sample(self, *, is_end: bool = False) -> None:
        rss_bytes = self._read_rss()
        container_bytes = self._read_container_memory()
        if rss_bytes is None and container_bytes is None:
            return
        with self._lock:
            if rss_bytes is not None:
                if self._start_rss_bytes is None:
                    self._start_rss_bytes = rss_bytes
                if self._max_rss_bytes is None or rss_bytes > self._max_rss_bytes:
                    self._max_rss_bytes = rss_bytes
                if is_end:
                    self._end_rss_bytes = rss_bytes
            if container_bytes is not None:
                if self._start_container_bytes is None:
                    self._start_container_bytes = container_bytes
                if self._max_container_bytes is None or container_bytes > self._max_container_bytes:
                    self._max_container_bytes = container_bytes
                if is_end:
                    self._end_container_bytes = container_bytes
            self._sample_count += 1

    def _run(self) -> None:
        while not self._stop.wait(self._interval_seconds):
            self._sample()

    def __enter__(self) -> "PhaseMemorySampler":
        self._sample()
        self._thread = Thread(target=self._run, name="phase-memory-sampler", daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_args: object) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join()
        self._sample(is_end=True)

    def metrics(self) -> dict[str, int | None]:
        """Return the phase-local RSS summary after the context exits."""
        with self._lock:
            start = self._start_rss_bytes
            end = self._end_rss_bytes
            maximum = self._max_rss_bytes
            container_start = self._start_container_bytes
            container_end = self._end_container_bytes
            container_maximum = self._max_container_bytes
            return {
                "rss_start_bytes": start,
                "rss_end_bytes": end,
                "rss_max_bytes": maximum,
                "rss_delta_bytes": None if start is None or end is None else end - start,
                "rss_peak_delta_bytes": None if start is None or maximum is None else maximum - start,
                "container_start_bytes": container_start,
                "container_end_bytes": container_end,
                "container_max_bytes": container_maximum,
                "container_delta_bytes": None if container_start is None or container_end is None else container_end - container_start,
                "container_peak_delta_bytes": None if container_start is None or container_maximum is None else container_maximum - container_start,
                "rss_sample_count": self._sample_count,
            }


class _TimeoutSession(requests.Session):
    """requests.Session that enforces a default timeout on every request."""

    def request(self, *args, **kwargs):
        kwargs.setdefault("timeout", TC_REQUEST_TIMEOUT)
        return super().request(*args, **kwargs)


try:
    from alive_progress import alive_bar as _alive_bar

    def alive_bar(*args, **kwargs):  # type: ignore[override]
        return _alive_bar(*args, **kwargs)

except ImportError:
    from contextlib import contextmanager

    @contextmanager  # type: ignore[no-redef]
    def alive_bar(total, **kwargs):
        yield lambda: None


TC_ROOT = os.environ.get("TC_ROOT_URL", "https://firefox-ci-tc.services.mozilla.com")
LOG_HEAD_BYTES = 20480  # 20 KB
LOG_TAIL_BYTES = 51200  # 50 KB
# Gzipped-artifact size at which we refuse to stream the log (GCS gunzips on the fly
# without honoring Range, so anything large means downloading the entire decompressed log).
LOG_MAX_GZIP_BYTES = 10 * 1024 * 1024  # 10 MB compressed
LOG_FETCH_MAX_SECONDS = 30  # hard wall-clock cap for the streamed read
LOG_FETCH_MAX_BYTES = 5 * 1024 * 1024  # hard byte cap for the streamed read
LOG_FULL_DECOMPRESSED_MAX_BYTES = 250 * 1024 * 1024
WPT_ERROR_SUMMARY_MAX_BYTES = 256 * 1024
WPT_ERROR_SUMMARY_MAX_SECONDS = 10

DEFAULT_PROVISIONER = "proj-autophone"
DEFAULT_WORKER_TYPE = "gecko-t-lambda-perf-a55"
DEFAULT_POLL_INTERVAL = 900  # seconds (15 minutes)
WORKER_REFRESH_INTERVAL = 300  # seconds between re-listing workers
WORKER_THREAD_COUNT = 8
TASK_STATUS_THREAD_COUNT = 8
TASK_DEFINITION_THREAD_COUNT = 4
TASK_DEFINITION_BATCH_SIZE = 32
UNRESOLVED_TASK_RUN_BATCH_SIZE = 1000
CONSECUTIVE_FAILURE_ALERT = 2
DEFAULT_WORKER_CONTACT_THRESHOLD_SECONDS = 60 * 60
DEVICEPOOL_DORMANT_REACTIVATION_SECONDS = 24 * 60 * 60
RECENT_TASK_WINDOW_LIMIT = 20


logger = logging.getLogger(__name__)


def _c(code: str, text: str, use_color: bool = True) -> str:
    return f"\033[{code}m{text}\033[0m" if use_color else text


def _natural_sort_key(value: str) -> Tuple[Tuple[int, object], ...]:
    """Sort embedded numeric fragments numerically, while ignoring case."""
    return tuple(
        (0, int(part)) if part.isdigit() else (1, part.lower())
        for part in re.split(r"(\d+)", value)
    )


def _parse_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _recent_task_window_continuity(
    previous_window: Optional[dict],
    current_window: List[Tuple[str, Optional[int]]],
) -> Tuple[Optional[bool], int]:
    """Classify recent-task continuity without mistaking an idle worker for a gap.

    An empty prior window means the worker had no retained task references at
    the preceding observation.  A later nonempty window is therefore the
    normal idle-to-active transition, not evidence that a retained window was
    skipped.  Only disjoint *nonempty* windows are an unprovable gap.
    """
    if previous_window is None:
        return None, 0
    previous_runs = set(map(tuple, previous_window["recent_tasks"]))
    overlap_count = len(previous_runs.intersection(current_window))
    return (True if not previous_runs else bool(overlap_count)), overlap_count


def _is_devicepool_dormant_reactivation(
    availability_mode: str,
    previous_window: Optional[dict],
    current_window: List[Tuple[str, Optional[int]]],
    observed_at: str,
) -> bool:
    """Recognize a wake-on-dispatch worker returning after retained tasks expire.

    TODO: Investigate equivalent resets on non-devicepool queues and decide
    whether this lifecycle rule should be generalized beyond ``listed`` pools.
    """
    if availability_mode != "listed" or previous_window is None:
        return False
    previous_at = _parse_datetime(previous_window.get("observed_at"))
    current_at = _parse_datetime(observed_at)
    return bool(
        previous_at and current_at
        and current_at - previous_at >= timedelta(seconds=DEVICEPOOL_DORMANT_REACTIVATION_SECONDS)
        and len(previous_window["recent_tasks"]) >= RECENT_TASK_WINDOW_LIMIT
        and len(current_window) == 1
    )


class _RequestRateLimiter:
    """Thread-safe spacing for a bounded stream of Queue requests."""

    def __init__(self, requests_per_second: float):
        self._interval = 1 / requests_per_second
        self._next_at = 0.0
        self._lock = Lock()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            scheduled_at = max(now, self._next_at)
            self._next_at = scheduled_at + self._interval
        delay = scheduled_at - now
        if delay > 0:
            time.sleep(delay)


class PoolClassifier:
    def __init__(
        self,
        provisioner: str,
        worker_type: str,
        results_dir: Optional[Path] = None,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
        use_color: bool = True,
        storage=None,
        worker_contact_threshold_seconds: Optional[int] = None,
        coverage_max_gap_seconds: Optional[int] = None,
        availability_mode: str = "recent_contact",
        show_progress: bool = True,
    ):
        self.provisioner = provisioner
        self.worker_type = worker_type
        self.results_dir = results_dir
        self.poll_interval = poll_interval
        if availability_mode not in AVAILABILITY_MODES:
            allowed = ", ".join(sorted(AVAILABILITY_MODES))
            raise ValueError(f"availability_mode must be one of: {allowed}")
        self.availability_mode = availability_mode
        if worker_contact_threshold_seconds is None:
            worker_contact_threshold_seconds = int(
                os.environ.get(
                    "WORKER_CONTACT_THRESHOLD_SECONDS",
                    str(DEFAULT_WORKER_CONTACT_THRESHOLD_SECONDS),
                ),
            )
        if worker_contact_threshold_seconds <= 0:
            raise ValueError("worker contact threshold must be greater than zero")
        self.worker_contact_threshold = timedelta(seconds=worker_contact_threshold_seconds)
        if coverage_max_gap_seconds is None:
            coverage_max_gap_seconds = int(
                os.environ.get("COLLECTION_COVERAGE_MAX_GAP_SECONDS", str(poll_interval * 2)),
            )
        if coverage_max_gap_seconds <= 0:
            raise ValueError("collection coverage max gap must be greater than zero")
        self.coverage_max_gap_seconds = coverage_max_gap_seconds
        self.queue_base = f"{TC_ROOT}/api/queue/v1"
        self.seen_task_runs: Dict[str, set] = {}  # terminal runs resolved during this scan
        self._interrupted = False
        self.use_color = use_color
        self.show_progress = show_progress
        self._cached_workers: List[dict] = []
        self._last_worker_refresh: float = 0.0
        self._cached_quarantined: Optional[Dict] = None
        self._cached_quarantine_details: Optional[Dict] = None
        self._last_quarantine_refresh: float = 0.0
        if storage is not None:
            self.storage = storage
        else:
            assert results_dir is not None, "results_dir required when no storage provided"
            pool_id = f"{provisioner}/{worker_type}"
            self.storage = SqliteStorage(pool_id=pool_id, results_dir=results_dir)
        self.tc_queue = None
        self.tc_worker_manager = None
        try:
            self._init_tc()
        except Exception as e:
            logger.warning("TC credentials unavailable at startup (%s). classify_cycle() will fail without them.", e)

    def _color(self, code: str, text: str) -> str:
        return _c(code, text, self.use_color)

    def _init_tc(self):
        tc_token_json = os.environ.get("TC_TOKEN_JSON")
        if tc_token_json:
            data = json.loads(tc_token_json)
        else:
            token_file = os.path.expanduser(os.environ.get("TC_TOKEN_FILE", "~/.tc_token"))
            with open(token_file) as f:
                data = json.load(f)
        tc_options = {
            "rootUrl": TC_ROOT,
            "credentials": {"clientId": data["clientId"], "accessToken": data["accessToken"]},
        }
        self.tc_queue = taskcluster.Queue(tc_options, session=_TimeoutSession())
        self.tc_worker_manager = taskcluster.WorkerManager(tc_options, session=_TimeoutSession())

    def _ensure_tc(self):
        """Initialize TC client if not already done; raises if credentials are unavailable."""
        if self.tc_queue is None:
            self._init_tc()

    def _init_db(self):
        self.storage.init_schema()
        mode_reset = self.storage.ensure_worker_availability_mode(
            self.availability_mode,
            datetime.now(timezone.utc).isoformat(),
        )
        self.storage.commit()
        if mode_reset:
            logger.warning(
                "[%s/%s] Availability mode changed to %s; reset incompatible availability history and coverage",
                self.provisioner,
                self.worker_type,
                self.availability_mode,
            )

    # --- TC API calls ---

    def _list_workers(self) -> List[dict]:
        self._ensure_tc()
        workers = []
        query: dict = {}
        page = 0
        while True:
            t = time.time()
            resp = self.tc_queue.listWorkers(self.provisioner, self.worker_type, query=query)
            logger.info(f"listWorkers page={page} {time.time() - t:.2f}s ({len(resp.get('workers', []))} workers)")
            workers.extend(resp.get("workers", []))
            token = resp.get("continuationToken")
            if not token:
                break
            query = {"continuationToken": token}
            page += 1
        return workers

    def _get_recent_tasks(self, worker_group: str, worker_id: str) -> List[dict]:
        self._ensure_tc()
        try:
            t = time.time()
            resp = self.tc_queue.getWorker(self.provisioner, self.worker_type, worker_group, worker_id)
            logger.info(f"getWorker {worker_id} {time.time() - t:.2f}s")
            return resp.get("recentTasks", [])
        except taskcluster.exceptions.TaskclusterRestFailure as e:
            if e.status_code == 404:
                return []
            raise

    def _get_task_status(self, task_id: str) -> Optional[dict]:
        self._ensure_tc()
        try:
            t = time.time()
            resp = self.tc_queue.status(task_id)
            logger.info(f"status {task_id} {time.time() - t:.2f}s")
            return resp
        except taskcluster.exceptions.TaskclusterRestFailure as e:
            if e.status_code == 404:
                return None
            raise

    def _record_job_source(self, task_id: str, classified_at: str) -> None:
        """Fetch a task definition once for source and job-family reporting."""
        if self._has_job_source(task_id):
            return
        self._write_job_source(task_id, self._fetch_job_source(task_id), classified_at)

    def _has_job_source(self, task_id: str) -> bool:
        return self.storage.has_task_metadata(task_id)

    def _fetch_job_source(self, task_id: str) -> TaskJobMetadata:
        """Fetch and classify compact metadata without accessing storage."""
        task = None
        retry = False
        try:
            if not self._interrupted:
                self._ensure_tc()
                task = self.tc_queue.task(task_id)
        except Exception as exc:
            retry = not isinstance(exc, taskcluster.exceptions.TaskclusterRestFailure) or exc.status_code not in (400, 404)
            logger.warning("%s: task-definition fetch failed: %s", task_id, exc)
        return classify_job_source(task), *task_job_metadata(task), retry

    def _write_job_source(self, task_id: str, metadata: TaskJobMetadata, classified_at: str) -> None:
        source, task_name, job_family, retry = metadata
        self.storage.record_task_source(
            task_id, source.source, int(source.method), classified_at, task_name=task_name, job_family=job_family,
            name_retry_enabled=retry,
        )

    def _get_task_definition_with_retry(
        self, task_id: str, retries: int, rate_limiter: _RequestRateLimiter,
    ) -> Optional[dict]:
        """Fetch one task definition with bounded retry/backoff."""
        for attempt in range(retries + 1):
            try:
                rate_limiter.wait()
                return self.tc_queue.task(task_id)
            except taskcluster.exceptions.TaskclusterRestFailure as exc:
                if exc.status_code in (400, 404):
                    logger.warning(
                        "%s: task definition is permanently unavailable (HTTP %s); recording unknown source",
                        task_id, exc.status_code,
                    )
                    return None
                if attempt == retries:
                    raise
                delay = 0.25 * (2**attempt)
                logger.warning("%s: task-definition fetch failed; retrying in %.2fs", task_id, delay)
                time.sleep(delay)
            except Exception:
                if attempt == retries:
                    raise
                delay = 0.25 * (2**attempt)
                logger.warning("%s: task-definition fetch failed; retrying in %.2fs", task_id, delay)
                time.sleep(delay)
        raise AssertionError("unreachable")

    def backfill_job_sources(
        self, batch_size: int = 500, concurrency: int = 5, retries: int = 2,
        requests_per_second: float = 5.0, should_stop: Optional[Callable[[], bool]] = None,
        not_before: Optional[str] = None,
    ) -> dict:
        """Classify one durable batch of task definitions missing source metadata."""
        if batch_size <= 0 or concurrency <= 0 or retries < 0 or requests_per_second <= 0:
            raise ValueError("batch_size, concurrency, and requests_per_second must be positive; retries must not be negative")
        self._ensure_tc()
        stats = {"selected_tasks": 0, "fetched": 0, "classified": 0, "unknown": 0, "errors": 0}
        task_ids = self.storage.list_task_ids_missing_source(batch_size, not_before=not_before)
        stats["selected_tasks"] = len(task_ids)
        if not task_ids:
            if should_stop is not None:
                stats["stop_requested"] = should_stop()
            return stats
        rate_limiter = _RequestRateLimiter(requests_per_second)
        fetched: Dict[str, Optional[dict]] = {}
        with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="job-source-backfill") as executor:
            futures = {
                executor.submit(self._get_task_definition_with_retry, task_id, retries, rate_limiter): task_id
                for task_id in task_ids
            }
            for future in as_completed(futures):
                task_id = futures[future]
                try:
                    fetched[task_id] = future.result()
                    if fetched[task_id] is not None:
                        stats["fetched"] += 1
                except Exception:
                    stats["errors"] += 1
                    logger.exception("%s: task-definition fetch failed after retries", task_id)
        classified_at = datetime.now(timezone.utc).isoformat()
        for task_id, task in fetched.items():
            source = classify_job_source(task)
            self._write_job_source(task_id, (source, *task_job_metadata(task), False), classified_at)
            stats["classified"] += 1
            if source.source == "unknown":
                stats["unknown"] += 1
        self.storage.commit()
        if should_stop is not None:
            stats["stop_requested"] = should_stop()
        logger.info("job-source backfill: %s", stats)
        return stats

    def _get_task_status_with_retry(
        self, task_id: str, retries: int, rate_limiter: _RequestRateLimiter,
    ) -> Optional[dict]:
        """Fetch Queue status with bounded retry/backoff for backfill work."""
        for attempt in range(retries + 1):
            try:
                rate_limiter.wait()
                return self._get_task_status(task_id)
            except Exception as exc:  # Queue clients expose several transient exception types.
                if attempt == retries:
                    raise
                delay = 0.25 * (2**attempt)
                logger.warning("%s: status fetch failed (%s); retrying in %.2fs", task_id, exc, delay)
                time.sleep(delay)
        raise AssertionError("unreachable")

    def backfill_start_lag(
        self, batch_size: int = 500, concurrency: int = 5, retries: int = 2, requests_per_second: float = 5.0,
        state_file: Optional[Path] = None, should_stop: Optional[Callable[[], bool]] = None,
        not_before: Optional[str] = None,
    ) -> dict:
        """Enrich one bounded batch of stored runs with Queue schedule metadata.

        This is intentionally separate from terminal-run collection: it updates
        only metadata that was absent when an existing result was first stored.
        Re-running it is safe because enriched rows no longer qualify.
        """
        if batch_size <= 0 or concurrency <= 0 or retries < 0 or requests_per_second <= 0:
            raise ValueError("batch_size, concurrency, and requests_per_second must be positive; retries must not be negative")
        self._ensure_tc()
        stats = {"selected_runs": 0, "selected_tasks": 0, "enriched_runs": 0, "expired_tasks": 0, "unmatched_runs": 0, "transient_failures": 0}
        with self.storage.classify_lock():
            state = self._load_backfill_state(state_file)
            pool_state = state.setdefault("pools", {}).setdefault(f"{self.provisioner}/{self.worker_type}", {})
            expired_task_ids = {item for item in pool_state.get("expired_task_ids", []) if isinstance(item, str)}
            unmatched_runs = {
                (item[0], item[1]) for item in pool_state.get("unmatched_runs", [])
                if isinstance(item, list) and len(item) == 2 and isinstance(item[0], str) and isinstance(item[1], int)
            }
            backlog = self.storage.count_task_runs_missing_schedule(not_before=not_before)
            logger.info(
                "[%s/%s] Start-lag backfill backlog: %d runs across %d tasks missing Queue scheduled metadata; "
                "state file skips %d expired tasks and %d unmatched runs",
                self.provisioner, self.worker_type, backlog["runs"], backlog["tasks"],
                len(expired_task_ids), len(unmatched_runs),
            )
            rows = []
            offset = 0
            while len(rows) < batch_size:
                candidates = self.storage.list_task_runs_missing_schedule(batch_size, offset, not_before=not_before)
                if not candidates:
                    break
                offset += len(candidates)
                for row in candidates:
                    key = (row["task_id"], row["run_id"])
                    if row["task_id"] in expired_task_ids or key in unmatched_runs:
                        continue
                    else:
                        rows.append(row)
                        if len(rows) == batch_size:
                            break
                if len(candidates) < batch_size:
                    break
            by_task: Dict[str, List[int]] = {}
            for row in rows:
                by_task.setdefault(row["task_id"], []).append(row["run_id"])
            stats["selected_runs"] = len(rows)
            stats["selected_tasks"] = len(by_task)
            if not by_task:
                if should_stop is not None:
                    stats["stop_requested"] = should_stop()
                return stats

            statuses: Dict[str, Optional[dict]] = {}
            rate_limiter = _RequestRateLimiter(requests_per_second)
            with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="start-lag-backfill") as executor:
                futures = {
                    executor.submit(self._get_task_status_with_retry, task_id, retries, rate_limiter): task_id
                    for task_id in by_task
                }
                for future in as_completed(futures):
                    task_id = futures[future]
                    try:
                        statuses[task_id] = future.result()
                    except Exception:
                        logger.exception("%s: status fetch failed after retries", task_id)
                        stats["transient_failures"] += 1

            for task_id, run_ids in by_task.items():
                status_response = statuses.get(task_id)
                if status_response is None:
                    # `None` is a definitive Queue 404; a missing key was a transient failure.
                    if task_id in statuses:
                        stats["expired_tasks"] += 1
                        expired_task_ids.add(task_id)
                    continue
                runs = {run.get("runId"): run for run in status_response.get("status", {}).get("runs", [])}
                for run_id in run_ids:
                    run = runs.get(run_id)
                    if not run or not run.get("scheduled"):
                        stats["unmatched_runs"] += 1
                        unmatched_runs.add((task_id, run_id))
                        continue
                    if self.storage.enrich_task_run_queue_metadata(
                        task_id, run_id, run["scheduled"], run.get("reasonCreated"),
                    ):
                        stats["enriched_runs"] += 1
            self.storage.commit()
            pool_state["expired_task_ids"] = sorted(expired_task_ids)
            pool_state["unmatched_runs"] = [list(item) for item in sorted(unmatched_runs)]
            self._save_backfill_state(state_file, state)
            if should_stop is not None:
                # Check only after the whole batch is durable. Callers use this
                # to stop between batches without losing Queue results or writes.
                stats["stop_requested"] = should_stop()
        logger.info("start-lag backfill: %s", stats)
        return stats

    @staticmethod
    def _load_backfill_state(state_file: Optional[Path]) -> dict:
        if state_file is None or not state_file.exists():
            return {"version": 1, "pools": {}}
        try:
            state = json.loads(state_file.read_text())
            if isinstance(state, dict) and isinstance(state.get("pools"), dict):
                return state
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("ignoring unreadable start-lag backfill state %s: %s", state_file, exc)
        return {"version": 1, "pools": {}}

    @staticmethod
    def _save_backfill_state(state_file: Optional[Path], state: dict) -> None:
        if state_file is None:
            return
        state_file.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=state_file.parent, delete=False) as output:
            json.dump(state, output, indent=2, sort_keys=True)
            output.write("\n")
            temporary_path = Path(output.name)
        temporary_path.replace(state_file)

    def _fetch_log_tail(self, task_id: str, run_id: int) -> Tuple[str, str]:
        """Fetch a bounded gzip artifact and retain its true plaintext head and tail.

        Requesting the gzip representation prevents Cloud Storage's decompressive
        transcoding, which otherwise ignores Range requests.  The complete gzip
        stream is still required to produce its plaintext tail, but decoding is
        streaming and retains only the fixed-size buffers.
        """
        url = f"{self.queue_base}/task/{task_id}/runs/{run_id}/artifacts/public/logs/live_backing.log"
        head_buf = bytearray()
        tail_buf: "collections.deque[int]" = collections.deque(maxlen=LOG_TAIL_BYTES)
        total = 0
        start = time.monotonic()
        try:
            with requests.get(url, headers={"Accept-Encoding": "gzip"}, stream=True, timeout=(10, 15)) as response:
                if response.status_code != 200:
                    logger.warning("fetch_compressed_log %s/%s status=%s", task_id, run_id, response.status_code)
                    return "", "unavailable" if response.status_code in (404, 410) else "retry"
                stored_length = response.headers.get("x-goog-stored-content-length") or response.headers.get("content-length")
                if stored_length is not None and int(stored_length) > LOG_MAX_GZIP_BYTES:
                    return "", "too_large"
                response.raw.decode_content = False
                with gzip.GzipFile(fileobj=response.raw, mode="rb") as stream:
                    while chunk := stream.read(65536):
                        total += len(chunk)
                        if total > LOG_FULL_DECOMPRESSED_MAX_BYTES or time.monotonic() - start > LOG_FETCH_MAX_SECONDS:
                            return "", "too_large"
                        if len(head_buf) < LOG_HEAD_BYTES:
                            head_buf.extend(chunk[: LOG_HEAD_BYTES - len(head_buf)])
                        tail_buf.extend(chunk)
        except (EOFError, OSError, requests.RequestException, ValueError) as exc:
            logger.warning("fetch_compressed_log %s/%s failed: %s", task_id, run_id, exc)
            return "", "retry"
        return bytes(head_buf).decode("utf-8", errors="replace") + bytes(tail_buf).decode("utf-8", errors="replace"), "ok"

    @staticmethod
    def _wpt_error_summary_has_unexpected_result(summary_text: str) -> bool:
        """Return whether WPT's compact error summary records an unexpected result."""
        for line in summary_text.splitlines():
            try:
                result = json.loads(line)
            except json.JSONDecodeError:
                continue
            if (
                result.get("action") == "test_result"
                and not result.get("known_intermittent")
                and result.get("status") != result.get("expected")
            ):
                return True
        return False

    def _fetch_wpt_error_summary_marker(self, task_id: str, run_id: int) -> bool:
        """Use WPT's compact result artifact after a bounded live-log fetch was cut short."""
        url = (
            f"{self.queue_base}/task/{task_id}/runs/{run_id}/artifacts/"
            "public/test_info/wpt_errorsummary.log"
        )
        summary = bytearray()
        start = time.monotonic()
        try:
            with requests.get(url, stream=True, timeout=(10, 10)) as response:
                if response.status_code != 200:
                    return False
                for chunk in response.iter_content(chunk_size=16384):
                    if not chunk:
                        continue
                    summary.extend(chunk)
                    if len(summary) >= WPT_ERROR_SUMMARY_MAX_BYTES:
                        break
                    if time.monotonic() - start > WPT_ERROR_SUMMARY_MAX_SECONDS:
                        break
        except requests.RequestException as exc:
            logger.info(f"fetch_wpt_error_summary {task_id}/{run_id} failed: {exc}")
            return False
        return self._wpt_error_summary_has_unexpected_result(summary.decode("utf-8", errors="replace"))

    def _classify(self, log_text: str, run_state: str, reason_resolved: Optional[str]) -> str:
        return classify_patterns(all_patterns(), log_text, run_state, reason_resolved)[0]

    # --- polling ---

    def _resolve_observed_task_runs(self, references: List[dict]) -> Tuple[Dict[str, List[Tuple]], bool]:
        """Resolve durable task-run references, returning terminal runs by worker."""
        by_task: Dict[str, List[dict]] = {}
        checked_at = datetime.now(timezone.utc).isoformat()
        for reference in references:
            task_id, run_id = reference["task_id"], reference["run_id"]
            if self.storage.record_task_run_check(task_id, run_id, checked_at):
                by_task.setdefault(task_id, []).append(reference)
        self.storage.commit()
        return self._apply_prepared_task_statuses(by_task, self._fetch_prepared_task_statuses(by_task))

    def _retry_unresolved_task_runs(self) -> Tuple[Dict[str, List[Tuple]], bool]:
        """Retry a bounded durable backlog, including rows from prior processes."""
        return self._resolve_observed_task_runs(
            self.storage.list_unresolved_task_runs(UNRESOLVED_TASK_RUN_BATCH_SIZE),
        )

    def _prepare_observed_task_run_batch(
        self, fetched_windows: List[Tuple[str, str, List[dict]]],
    ) -> Tuple[Dict[str, List[dict]], Dict[str, Optional[bool]], bool]:
        """Durably prepare observed runs for Queue status I/O on this thread.

        ``getWorker`` calls happen in worker-pool threads, but every storage
        operation here deliberately happens on the classify thread.  The
        returned references are grouped for one Queue request per task and
        retain their worker and worker-group routing information for the
        eventual result-application phase.
        """
        continuity_by_worker: Dict[str, Optional[bool]] = {}
        reset_details: Dict[str, tuple[str, dict, list, int]] = {}
        dormant_reactivation_by_worker: Dict[str, tuple[str, str, dict, list, int]] = {}
        references_by_key: Dict[Tuple[str, str, Optional[int]], dict] = {}
        window_observed = False
        observed_at = datetime.now(timezone.utc).isoformat()
        recent_run_ids = [
            (task["taskId"], task.get("runId"))
            for _worker_id, _worker_group, recent in fetched_windows
            for task in recent
            if task.get("taskId")
        ]
        lookup_started = time.monotonic()
        terminal_runs = self.storage.get_terminal_task_runs(recent_run_ids)
        logger.info(
            "terminal task-run lookup: pool=%s/%s references=%d terminal=%d duration_seconds=%.3f",
            self.provisioner, self.worker_type, len(recent_run_ids), len(terminal_runs),
            time.monotonic() - lookup_started,
        )

        for worker_id, worker_group, recent in fetched_windows:
            window = [
                (task.get("taskId"), task.get("runId"))
                for task in recent
                if task.get("taskId")
            ]
            previous_window = self.storage.get_recent_task_window(worker_id)
            if not window:
                self.storage.record_recent_task_window(worker_id, worker_group, window, observed_at)
                continue
            window_observed = True
            continuity_by_worker[worker_id], overlap_count = _recent_task_window_continuity(
                previous_window, window,
            )
            if continuity_by_worker[worker_id] is False and _is_devicepool_dormant_reactivation(
                self.availability_mode, previous_window, window, observed_at,
            ):
                dormant_reactivation_by_worker[worker_id] = (
                    worker_id, worker_group, previous_window, window, overlap_count,
                )
            if continuity_by_worker[worker_id] is False:
                reset_details[worker_id] = (worker_group, previous_window, window, overlap_count)
            self.storage.record_recent_task_window(worker_id, worker_group, window, observed_at)
            for task_id, run_id in window:
                if (task_id, run_id) in terminal_runs or (task_id, run_id) in self.seen_task_runs.get(worker_id, ()):
                    continue
                self.storage.record_observed_task_run(task_id, worker_id, run_id, observed_at)
                references_by_key[(task_id, worker_id, run_id)] = {
                    "task_id": task_id,
                    "worker_id": worker_id,
                    "worker_group": worker_group,
                    "run_id": run_id,
                }

        # A cohort of reset windows is a collection interruption, not a set of
        # independent devicepool wake-ups.  Keep its strict coverage break.
        interrupted_workers = [worker_id for worker_id, continuity in continuity_by_worker.items() if continuity is False]
        general_interruption = len(interrupted_workers) >= 5
        for worker_id in interrupted_workers:
            worker_group, previous_window, current_window, overlap_count = reset_details[worker_id]
            if worker_id in dormant_reactivation_by_worker and not general_interruption:
                continuity_by_worker[worker_id] = True
                reason = "dormant_reactivation"
            else:
                reason = "recent_tasks_no_overlap"
            self.storage.record_task_run_coverage_event(
                observed_at, reason, worker_id, worker_group, previous_window, current_window, overlap_count,
            )

        # Newly observed rows are now visible to the restart-safe backlog
        # query.  Merge that bounded backlog before marking attempts so an
        # interrupted previous process receives the same durable treatment.
        for reference in self.storage.list_unresolved_task_runs(UNRESOLVED_TASK_RUN_BATCH_SIZE):
            key = (reference["task_id"], reference["worker_id"], reference["run_id"])
            references_by_key.setdefault(key, {
                "task_id": reference["task_id"],
                "worker_id": reference["worker_id"],
                "worker_group": None,
                "run_id": reference["run_id"],
            })

        checked_at = datetime.now(timezone.utc).isoformat()
        by_task: Dict[str, List[dict]] = {}
        for reference in references_by_key.values():
            self.storage.record_task_run_check(
                reference["task_id"], reference["run_id"], checked_at,
            )
            by_task.setdefault(reference["task_id"], []).append(reference)

        # A crash after this commit leaves each reference retryable, with its
        # last attempted timestamp intact.  Queue I/O must start only after it.
        self.storage.commit()
        return by_task, continuity_by_worker, window_observed

    def _fetch_prepared_task_statuses(
        self, references_by_task: Dict[str, List[dict]],
    ) -> Dict[str, Tuple[str, Optional[dict], Optional[str]]]:
        """Fetch one Queue status per prepared task without touching state.

        Results are tagged as ``ok``, ``not_found`` (the Queue's definitive
        404), or ``error`` (a retryable transport/API failure).  Applying those
        results remains a classify-thread responsibility.
        """
        if not references_by_task:
            return {}

        def fetch(task_id: str) -> Tuple[str, Optional[dict], Optional[str]]:
            try:
                response = self._get_task_status(task_id)
            except Exception as exc:
                logger.warning("%s: status fetch error: %s", task_id, exc)
                return "error", None, None
            if response is None:
                return "not_found", None, None
            return "ok", response, datetime.now(timezone.utc).isoformat()

        results: Dict[str, Tuple[str, Optional[dict], Optional[str]]] = {}
        with ThreadPoolExecutor(
            max_workers=min(TASK_STATUS_THREAD_COUNT, len(references_by_task)),
            thread_name_prefix="queue-status",
        ) as executor:
            futures = {
                executor.submit(fetch, task_id): task_id
                for task_id in references_by_task
            }
            for future in as_completed(futures):
                results[futures[future]] = future.result()
        return results

    def _apply_prepared_task_statuses(
        self,
        references_by_task: Dict[str, List[dict]],
        status_results: Dict[str, Tuple[str, Optional[dict], Optional[str]]],
    ) -> Tuple[Dict[str, List[Tuple]], bool]:
        """Apply Queue outcomes on the classify thread and return terminals."""
        terminal_by_worker: Dict[str, List[Tuple]] = {}
        complete = True
        for task_id, references in references_by_task.items():
            outcome, status_response, fetched_at = status_results.get(task_id, ("error", None, None))
            runs = {}
            if outcome == "ok":
                try:
                    runs = {run["runId"]: run for run in status_response["status"]["runs"]}
                except (KeyError, TypeError):
                    outcome = "error"
            for reference in references:
                worker_id, run_id = reference["worker_id"], reference["run_id"]
                run = runs.get(run_id)
                result = outcome
                if outcome == "ok":
                    if run is None:
                        result = "run_missing"
                    elif not run.get("workerId") or run.get("state") not in QUEUE_STATES:
                        result = "error"
                    else:
                        result = "available" if run["workerId"] == worker_id else "worker_mismatch"
                if result not in {"available", "not_found"}:
                    complete = False
                became_terminal = self.storage.record_queue_evidence(
                    task_id, run_id, result, fetched_at if result == "available" else None,
                    run if result == "available" else None, reference.get("worker_group"),
                )
                if result == "not_found" or (result == "available" and became_terminal):
                    self.seen_task_runs.setdefault(worker_id, set()).add((task_id, run_id))
                if became_terminal and result == "available":
                    terminal_by_worker.setdefault(worker_id, []).append((
                        task_id, run_id, run["state"], run.get("started"), run.get("resolved"),
                        run.get("reasonResolved"), run.get("scheduled"), run.get("reasonCreated"),
                    ))
        # Release Queue I/O from the outcome/counter transaction before fetching logs.
        self.storage.commit()
        return terminal_by_worker, complete

    def _process_recent_task_window(
        self, worker_id: str, worker_group: str, recent: List[dict],
    ) -> Tuple[List[Tuple], bool, Optional[bool], bool]:
        """Persist and resolve one worker's already-fetched recent-task window."""
        window = [(task.get("taskId"), task.get("runId")) for task in recent if task.get("taskId")]
        terminal_runs = self.storage.get_terminal_task_runs(window)
        references = []
        observed_at = datetime.now(timezone.utc).isoformat()
        previous_window = self.storage.get_recent_task_window(worker_id)
        if window:
            continuity, overlap_count = _recent_task_window_continuity(previous_window, window)
            if continuity is False:
                self.storage.record_task_run_coverage_event(
                    observed_at, "recent_tasks_no_overlap", worker_id, worker_group,
                    previous_window, window, overlap_count,
                )
        else:
            continuity = None
        self.storage.record_recent_task_window(worker_id, worker_group, window, observed_at)
        for task in recent:
            task_id = task.get("taskId")
            run_id = task.get("runId")
            if task_id and (task_id, run_id) not in terminal_runs and (task_id, run_id) not in self.seen_task_runs.get(worker_id, ()):
                self.storage.record_observed_task_run(task_id, worker_id, run_id, observed_at)
                references.append({"task_id": task_id, "worker_id": worker_id, "run_id": run_id})
        # getWorker references must be durable before any Queue status request.
        self.storage.commit()
        if references:
            logger.debug("  %s: checking %d recent task run(s)", worker_id, len(references))
        resolved, complete = self._resolve_observed_task_runs(references)
        return resolved.get(worker_id, []), complete, continuity, bool(window)

    def _new_terminal_tasks_with_continuity(
        self, worker_id: str, worker_group: str,
    ) -> Tuple[List[Tuple], bool, Optional[bool], bool]:
        """Fetch, persist, and resolve recent references for direct callers."""
        try:
            recent = self._get_recent_tasks(worker_group, worker_id)
        except Exception as exc:
            logger.warning("%s: failed to fetch recent tasks: %s", worker_id, exc)
            return [], False, False, True
        return self._process_recent_task_window(worker_id, worker_group, recent)

    def _new_terminal_tasks(self, worker_id: str, worker_group: str) -> Tuple[List[Tuple], bool]:
        """Return newly terminal task runs, retaining the legacy private API."""
        tasks, complete, _continuity, _window_observed = self._new_terminal_tasks_with_continuity(worker_id, worker_group)
        return tasks, complete

    def _poll_one_worker(self, worker: dict) -> Tuple[str, str, Optional[List[dict]], Optional[str]]:
        """Fetch only: the main thread owns storage transactions."""
        worker_id = worker["workerId"]
        worker_group = worker["workerGroup"]
        logger.debug(f"  polling {worker_id}")
        try:
            return worker_id, worker_group, self._get_recent_tasks(worker_group, worker_id), None
        except Exception as exc:
            logger.warning("%s: failed to fetch recent tasks: %s", worker_id, exc)
            return worker_id, worker_group, None, type(exc).__name__

    def _record_collection_coverage(
        self,
        source: str,
        success: bool,
        observed_at: Optional[datetime] = None,
    ) -> None:
        observed_at = observed_at or datetime.now(timezone.utc)
        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        self.storage.record_collection_coverage(
            source,
            observed_at.astimezone(timezone.utc).isoformat(),
            success,
            None if source == "task_runs" else self.coverage_max_gap_seconds,
        )
        self.storage.commit()

    def _record_worker_availability(
        self,
        workers: List[dict],
        observed_at: Optional[datetime] = None,
    ) -> int:
        """Persist availability state and transitions for one worker-list observation."""
        observed_at = observed_at or datetime.now(timezone.utc)
        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        observed_at = observed_at.astimezone(timezone.utc)
        observed_iso = observed_at.isoformat()
        previous_states = self.storage.get_worker_availability_states()
        observed_workers = {worker["workerId"]: worker for worker in workers}
        worker_ids = set(previous_states) | set(observed_workers)
        transition_count = 0

        for worker_id in sorted(worker_ids):
            worker = observed_workers.get(worker_id)
            previous = previous_states.get(worker_id)
            previous_last_contact = _parse_datetime(previous.get("last_contact")) if previous else None
            if worker is not None:
                worker_group = worker.get("workerGroup")
                observed_last_contact = _parse_datetime(worker.get("lastDateActive"))
                last_contact = max(
                    (value for value in (previous_last_contact, observed_last_contact) if value is not None),
                    default=None,
                )
                quarantine_until_raw = worker.get("quarantineUntil")
            else:
                worker_group = previous.get("worker_group")
                last_contact = previous_last_contact
                quarantine_until_raw = previous.get("quarantine_until")

            quarantine_until = _parse_datetime(quarantine_until_raw)
            quarantined = quarantine_until is not None and quarantine_until > observed_at
            if self.availability_mode == "listed":
                available = worker is not None and not quarantined
            else:
                available = (
                    last_contact is not None
                    and last_contact + self.worker_contact_threshold > observed_at
                    and not quarantined
                )

            previous_available = bool(previous["available"]) if previous else None
            previous_quarantined = bool(previous["quarantined"]) if previous else None
            reason = None
            if previous is None:
                if quarantined:
                    reason = "quarantine"
                elif available:
                    reason = "listed" if self.availability_mode == "listed" else "online"
                else:
                    reason = "not_listed" if self.availability_mode == "listed" else "contact_timeout"
            elif previous_quarantined != quarantined:
                reason = "quarantine" if quarantined else "unquarantine"
            elif previous_available != available:
                if self.availability_mode == "listed":
                    reason = "listed" if available else "not_listed"
                else:
                    reason = "return" if available else "contact_timeout"

            if reason in ("listed", "not_listed"):
                effective_at = observed_at
            elif reason in ("online", "return") and last_contact is not None:
                effective_at = last_contact
            elif reason == "contact_timeout" and last_contact is not None:
                effective_at = last_contact + self.worker_contact_threshold
            elif reason is not None:
                effective_at = observed_at
            else:
                effective_at = _parse_datetime(previous["effective_at"]) or observed_at

            last_contact_iso = last_contact.isoformat() if last_contact else None
            quarantine_until_iso = quarantine_until.isoformat() if quarantine_until else None
            state_reason = reason or previous["reason"]
            effective_iso = effective_at.isoformat()

            if reason is not None:
                self.storage.record_worker_availability_transition(
                    worker_id,
                    worker_group,
                    available,
                    quarantined,
                    last_contact_iso,
                    quarantine_until_iso,
                    reason,
                    effective_iso,
                    observed_iso,
                )
                transition_count += 1

            self.storage.upsert_worker_availability_state(
                worker_id,
                worker_group,
                available,
                quarantined,
                last_contact_iso,
                quarantine_until_iso,
                state_reason,
                effective_iso,
                observed_iso,
            )

        self.storage.commit()
        return transition_count

    def _process_results(
        self, worker_id: str, terminal_tasks: List[Tuple], bar=None, worker_group: str | None = None,
        *, prefetched: dict[str, TaskJobMetadata] | None = None,
    ) -> collections.Counter:
        """Persist terminal tasks and return counts grouped by failure category."""
        category_counts: collections.Counter = collections.Counter()

        for task in terminal_tasks:
            task_id, run_id, run_state, started, resolved, reason_resolved, *timing = task
            if self._interrupted:
                break
            if bar:
                bar()
            if prefetched is None:
                # Direct callers can supply a terminal result without the scan pipeline.
                observed = datetime.now(timezone.utc).isoformat()
                scheduled, reason_created = (timing + [None, None])[:2]
                self.storage.record_observed_task_run(task_id, worker_id, run_id, observed)
                self.storage.record_queue_evidence(task_id, run_id, "available", None, {
                    "workerId": worker_id, "state": run_state, "started": started, "resolved": resolved,
                    "reasonResolved": reason_resolved, "scheduled": scheduled, "reasonCreated": reason_created,
                }, worker_group)
                self.storage.commit()
                self._record_job_source(task_id, observed)
            elif task_id in prefetched:
                self._write_job_source(task_id, prefetched.pop(task_id), datetime.now(timezone.utc).isoformat())
            if run_state == "completed":
                logger.info("  %s: completed task=%s run=%s", worker_id, task_id, run_id)
                self.storage.commit()
                continue
            # Persist fetched metadata and release any write transaction before log I/O.
            self.storage.commit()
            log_text, fetch_status = self._fetch_log_tail(task_id, run_id) if run_id is not None else ("", "unavailable")
            if self._interrupted:
                break
            category = self._classify(log_text, run_state, reason_resolved)
            classified_at = datetime.now(timezone.utc).isoformat()
            if fetch_status == "retry" and category == "unclassified":
                self.storage.defer_task_classification(task_id, run_id, classified_at)
            elif self.storage.complete_task_classification(task_id, run_id, category, classified_at):
                if category == "unclassified" and log_text:
                    self._save_unclassified(task_id, run_id, worker_id, log_text)
                self.storage.update_worker_last_category(task_id, worker_id, category, run_id=run_id)
                category_counts[category] += 1
                logger.info("  %s: %s task=%s run=%s → %s", worker_id, run_state, task_id, run_id, category)
            self.storage.commit()

        return category_counts

    def _process_terminal_batches(self, poll_results, bar, names_attempted=()) -> collections.Counter:
        """Overlap definition requests in bounded batches, then persist in scan order."""
        category_counts: collections.Counter = collections.Counter()
        tasks = (
            ((worker_id, worker_group), task)
            for worker_id, worker_group, terminal_tasks in poll_results
            for task in terminal_tasks
        )
        attempted: set[str] = set()
        fetch_seconds = 0.0
        with ThreadPoolExecutor(max_workers=TASK_DEFINITION_THREAD_COUNT, thread_name_prefix="queue-definition") as executor:
            for batch in batched(tasks, TASK_DEFINITION_BATCH_SIZE):
                if self._interrupted:
                    break
                task_ids = [
                    task_id for task_id in dict.fromkeys(task[0] for _, task in batch)
                    if task_id not in names_attempted and task_id not in attempted and not self._has_job_source(task_id)
                ]
                started = time.monotonic()
                prefetched = dict(zip(task_ids, executor.map(self._fetch_job_source, task_ids), strict=True))
                fetch_seconds += time.monotonic() - started
                attempted.update(task_ids)
                for (worker_id, worker_group), worker_tasks in groupby(batch, key=lambda row: row[0]):
                    if self._interrupted:
                        break
                    category_counts.update(self._process_results(
                        worker_id, [task for _, task in worker_tasks], bar, worker_group, prefetched=prefetched,
                    ))
        if attempted:
            logger.info(
                "task definition fetches: pool=%s/%s tasks=%d wait_seconds=%.2f",
                self.provisioner, self.worker_type, len(attempted), fetch_seconds,
            )
        return category_counts

    def _collect_active_job_names(self) -> set[str]:
        attempted: set[str] = set()
        candidates = self.storage.list_task_name_candidates(TASK_DEFINITION_BATCH_SIZE * 4)
        if not candidates:
            return attempted
        with ThreadPoolExecutor(max_workers=TASK_DEFINITION_THREAD_COUNT, thread_name_prefix="queue-name") as executor:
            for batch in batched((row["task_id"] for row in candidates), TASK_DEFINITION_BATCH_SIZE):
                if self._interrupted:
                    break
                metadata = list(executor.map(self._fetch_job_source, batch))
                if self._interrupted:
                    break
                fetched_at = datetime.now(timezone.utc).isoformat()
                for task_id, values in zip(batch, metadata, strict=True):
                    self._write_job_source(task_id, values, fetched_at)
                self.storage.commit()
                attempted.update(batch)
        return attempted

    # --- main loop ---

    def classify_cycle(
        self,
        workers: Optional[List[dict]] = None,
        availability_collection_success: Optional[bool] = True,
    ) -> dict:
        """One classify pass: poll all workers, process results, write reports. Returns summary dict."""
        with self.storage.classify_lock():
            self.seen_task_runs.clear()
            if workers is None:
                now = time.time()
                if now - self._last_worker_refresh > WORKER_REFRESH_INTERVAL or not self._cached_workers:
                    try:
                        self._cached_workers = self._list_workers()
                    except Exception:
                        self._record_collection_coverage("worker_availability", False)
                        raise
                    availability_collection_success = True
                    self._last_worker_refresh = now
                    self._backfill_worker_groups(self._cached_workers)
                    logger.info(f"Worker list refreshed: {len(self._cached_workers)} workers")
                else:
                    availability_collection_success = None
                workers = self._cached_workers

            availability_transitions = 0
            if availability_collection_success is not False:
                availability_transitions = self._record_worker_availability(workers)
            if availability_collection_success is not None:
                self._record_collection_coverage("worker_availability", availability_collection_success)

            total_workers = len(workers)
            logger.info(f"Scanning {total_workers} workers...")
            poll_results = []
            scanned = 0
            task_coverage_observed = False
            task_coverage_continuous = True
            task_window_fetch_failed = False
            fetched_windows = []
            phase_metrics = {}
            with PhaseMemorySampler() as poll_memory:
                poll_started = time.monotonic()
                thread_pool = ThreadPool(WORKER_THREAD_COUNT)
                terminated = False
                try:
                    progress_bar = (
                        alive_bar(total_workers, title="scanning workers", enrich_print=False)
                        if self.show_progress else nullcontext(lambda: None)
                    )
                    with progress_bar as bar:
                        for worker_id, worker_group, recent, error_type in thread_pool.imap_unordered(
                            self._poll_one_worker,
                            workers,
                        ):
                            scanned += 1
                            bar()
                            if recent is None:
                                # Keep coverage pending after a transient getWorker
                                # failure.  A later overlapping window bridges the
                                # missing poll; a later non-overlap proves a gap.
                                task_window_fetch_failed = True
                                self.storage.record_task_run_coverage_event(
                                    datetime.now(timezone.utc).isoformat(), "get_worker_error", worker_id, worker_group,
                                    self.storage.get_recent_task_window(worker_id), None, None, error_type,
                                )
                            else:
                                fetched_windows.append((worker_id, worker_group, recent))
                            if self._interrupted:
                                thread_pool.terminate()
                                terminated = True
                                break
                except Exception as e:
                    logger.warning(f"Poll error: {e}")
                    task_coverage_observed = True
                    task_coverage_continuous = False
                    thread_pool.terminate()
                    terminated = True
                finally:
                    if not terminated:
                        thread_pool.close()
                    thread_pool.join()
            phase_metrics["worker_poll"] = {
                "duration_seconds": time.monotonic() - poll_started,
                "workers": total_workers,
                "scanned": scanned,
                **poll_memory.metrics(),
            }

            # getWorker requests are parallel, but all storage state changes
            # happen here on the classify thread.  PostgresStorage deliberately
            # owns one transaction connection per classifier instance.
            with PhaseMemorySampler() as preparation_memory:
                preparation_started = time.monotonic()
                prepared_by_task, continuity_by_worker, window_observed = self._prepare_observed_task_run_batch(
                    fetched_windows,
                )
            phase_metrics["task_preparation"] = {
                "duration_seconds": time.monotonic() - preparation_started,
                "worker_windows": len(fetched_windows),
                "tasks": len(prepared_by_task),
                **preparation_memory.metrics(),
            }
            if window_observed:
                task_coverage_observed = True
                task_coverage_continuous = task_coverage_continuous and all(
                    continuity is not False for continuity in continuity_by_worker.values()
                )

            with PhaseMemorySampler() as status_memory:
                status_started = time.monotonic()
                status_results = self._fetch_prepared_task_statuses(prepared_by_task)
                resolved, _complete = self._apply_prepared_task_statuses(
                    prepared_by_task, status_results,
                )
            phase_metrics["task_status"] = {
                "duration_seconds": time.monotonic() - status_started,
                "tasks": len(prepared_by_task),
                **status_memory.metrics(),
            }
            prepared_references = [
                reference for references in prepared_by_task.values() for reference in references
            ]
            worker_groups = {
                reference["worker_id"]: reference["worker_group"]
                for reference in prepared_references
                if reference["worker_group"] is not None
            }
            poll_results.extend(
                (worker_id, worker_groups.get(worker_id), terminal_tasks)
                for worker_id, terminal_tasks in resolved.items()
            )

            polls_complete = scanned == total_workers and not terminated and not self._interrupted
            # A fetch failure is recoverable only when no fetched worker has
            # already proved a discontinuity in this pass.
            if task_coverage_observed and (not task_window_fetch_failed or not task_coverage_continuous):
                self._record_collection_coverage(
                    "task_runs",
                    task_coverage_continuous and polls_complete,
                )

            new_total = sum(len(tasks) for _, _wg, tasks in poll_results)
            new_identities = {(task[0], task[1]) for _, _, tasks in poll_results for task in tasks}
            pending = []
            for row in self.storage.list_pending_classifications(UNRESOLVED_TASK_RUN_BATCH_SIZE + new_total):
                if (row["task_id"], row["run_id"]) in new_identities:
                    continue
                pending.append((row["worker_id"], None, [tuple(row[key] for key in (
                    "task_id", "run_id", "run_state", "run_started", "run_resolved", "reason_resolved",
                    "run_scheduled", "reason_created",
                ))]))
                if len(pending) == UNRESOLVED_TASK_RUN_BATCH_SIZE:
                    break
            poll_results.extend(pending)
            processing_total = new_total + len(pending)

            with PhaseMemorySampler() as terminal_memory:
                terminal_started = time.monotonic()
                category_counts: collections.Counter = collections.Counter()
                names_attempted = self._collect_active_job_names() if not self._interrupted else set()
                if processing_total > 0 and not self._interrupted:
                    progress_bar = (
                        alive_bar(processing_total, title="processing tasks", enrich_print=False)
                        if self.show_progress else nullcontext(lambda: None)
                    )
                    with progress_bar as bar:
                        category_counts = self._process_terminal_batches(poll_results, bar, names_attempted)

            phase_metrics["terminal_task_processing"] = {
                "duration_seconds": time.monotonic() - terminal_started,
                "terminal_tasks": new_total,
                **terminal_memory.metrics(),
            }

            self._update_reports()

            alerting_count = self.storage.count_alerting(CONSECUTIVE_FAILURE_ALERT)
            scan_summary = (
                f"{scanned}/{total_workers} workers" if scanned < total_workers else f"{total_workers} workers"
            )
            alert_str = self._color("1;31" if alerting_count > 0 else "1;32", str(alerting_count))
            logger.info(
                f"Scan done: {scan_summary} scanned, {new_total} new terminal tasks, "
                f"{availability_transitions} availability transitions, "
                f"{alert_str} workers with ≥{CONSECUTIVE_FAILURE_ALERT} consecutive failures.",
            )
            logger.info("classify memory phases: %s", phase_metrics)
            return {
                "scanned": scanned,
                "total_workers": total_workers,
                "new_terminal": new_total,
                "category_counts": dict(category_counts),
                "alerting": alerting_count,
                "availability_transitions": availability_transitions,
                "memory_phases": phase_metrics,
            }

    def run(self):
        signal.signal(signal.SIGINT, self._handle_interrupt)
        self._init_db()
        logger.info(f"Pool classifier starting: {self.provisioner}/{self.worker_type}")
        if self.results_dir:
            logger.info(f"Results dir: {self.results_dir.resolve()}")

        workers: List[dict] = []
        last_worker_refresh = 0.0

        while not self._interrupted:
            now = time.time()
            availability_collection_success = None
            if now - last_worker_refresh > WORKER_REFRESH_INTERVAL or not workers:
                try:
                    workers = self._list_workers()
                    last_worker_refresh = now
                    availability_collection_success = True
                    logger.info(f"Worker list: {len(workers)} workers in pool")
                    self._backfill_worker_groups(workers)
                except Exception as e:
                    logger.warning(f"Failed to refresh worker list: {e}")
                    availability_collection_success = False

            summary = self.classify_cycle(
                workers,
                availability_collection_success=availability_collection_success,
            )
            alert_str = self._color("1;31" if summary["alerting"] > 0 else "1;32", str(summary["alerting"]))
            logger.info(
                f"{alert_str} workers with ≥{CONSECUTIVE_FAILURE_ALERT} consecutive failures. "
                f"{'Interrupted.' if self._interrupted else f'Sleeping {human_delta(self.poll_interval)}...'}",
            )

            for _ in range(self.poll_interval):
                if self._interrupted:
                    break
                time.sleep(1)

        logger.info("Interrupted — exiting.")
        self.storage.close()
        sys.exit(0)

    def reclassify_unclassified(self, target_category: str = "unclassified", save_unmatched_logs: bool = False):
        """Replace a classification only after enough evidence is available."""
        self._init_db()
        unmatched_dir = self.results_dir / "reclassify_logs" / target_category if self.results_dir else None
        if save_unmatched_logs and unmatched_dir:
            if unmatched_dir.exists():
                for path in unmatched_dir.glob("*.log"):
                    path.unlink()
            unmatched_dir.mkdir(parents=True, exist_ok=True)

        reclassified = 0
        with self.storage.classify_lock():
            for row in self.storage.db_rows_for_category(target_category):
                if self._interrupted:
                    break
                task_id, run_id = row["task_id"], row["run_id"]
                saved = self.storage.get_saved_run_log(task_id, run_id)
                if saved:
                    log_text, log_ref = saved
                else:
                    log_ref = None
                    log_text, _status = self._fetch_log_tail(task_id, run_id) if run_id is not None else ("", "unavailable")
                if self._interrupted:
                    break
                category = self._classify(log_text, row["run_state"], row["reason_resolved"])
                if category == "unclassified" and (not log_text or target_category != "unclassified"):
                    if save_unmatched_logs and unmatched_dir and log_text:
                        (unmatched_dir / f"{task_id}-{run_id}.log").write_text(log_text)
                    continue
                if self.storage.replace_task_classification(task_id, run_id, category, datetime.now(timezone.utc).isoformat()):
                    self.storage.update_worker_last_category(task_id, row["worker_id"], category, run_id=run_id)
                    if log_ref is not None and category != "unclassified":
                        log_ref.unlink()
                    elif log_ref is None and category == "unclassified" and log_text:
                        self._save_unclassified(task_id, run_id, row["worker_id"], log_text)
                    if category != target_category:
                        reclassified += 1
                self.storage.commit()
        logger.info("Reclassified %d task runs", reclassified)

    def _save_unclassified(self, task_id: str, run_id: int, worker_id: str, log_text: str):
        self.storage.save_unclassified_log(task_id, run_id, worker_id, log_text)
        logger.info(f"  saved unclassified log for task={task_id}")

    def _handle_interrupt(self, sig, frame):
        if self._interrupted:
            sys.exit(130)
        self._interrupted = True
        msg = _c("1;33", "[Ctrl-C] Will stop at next best time. Press again to exit immediately.", self.use_color)
        print(f"\n{msg}", file=sys.stderr)

    # --- reports ---

    def _query_workers(self) -> Dict[str, dict]:
        return self.storage.query_workers()

    def _fmt_dt(self, iso: Optional[str]) -> str:
        if not iso:
            return ""
        return iso[:19].replace("T", " ") + " UTC"

    def _top_category(self, worker_state: dict) -> str:
        cats = worker_state.get("failures_by_category", {})
        if not cats:
            return ""
        return max(cats, key=lambda k: cats[k])

    def _quarantine_duration(self, until_iso: Optional[str]) -> str:
        """Return human-readable time remaining in quarantine, or 'expired'."""
        if not until_iso:
            return ""
        try:
            until = datetime.fromisoformat(until_iso.replace("Z", "+00:00"))
            remaining = (until - datetime.now(timezone.utc)).total_seconds()
            if remaining <= 0:
                return "expired"
            return human_delta(remaining)
        except Exception:
            return ""

    def _top_offenders(self, category: str, n: int = 5, since: Optional[str] = None) -> List[Tuple[str, int]]:
        return self.storage.top_offenders(category, n=n, since=since)

    def _top_offenders_by_category(self, since: str, n: int = 5) -> Dict[str, List[Tuple[str, int]]]:
        return self.storage.top_offenders_by_category(since, n=n)

    def _recent_failure_summary(self, since: str, n: int = 5) -> Dict[str, dict]:
        return self.storage.recent_failure_summary(since, n=n)

    def _sr_pct(self, worker_state: dict) -> Optional[float]:
        s = worker_state.get("successes", 0)
        f = worker_state.get("failures", 0)
        return self._sr_from_counts(s, f)

    def _sr_from_counts(self, succ: int, fail: int) -> Optional[float]:
        total = succ + fail
        if total == 0:
            return None
        return succ / total

    def _query_windowed_sr(self) -> Dict[str, dict]:
        return self.storage.query_windowed_sr()

    def _query_heatmap(self, since: str) -> Dict[str, Dict[int, dict]]:
        severity_map = {
            "critical": categories_by_severity("critical"),
            "high": categories_by_severity("high"),
            "low": categories_by_severity("low"),
        }
        return self.storage.query_heatmap(since, severity_map=severity_map)

    def _list_quarantined_workers(self) -> Dict[str, Optional[str]]:
        """Return dict of worker_id -> quarantineUntil (ISO string) for quarantined workers."""
        quarantined: Dict[str, Optional[str]] = {}
        query: dict = {"quarantined": "true"}
        try:
            while True:
                resp = self.tc_queue.listWorkers(self.provisioner, self.worker_type, query=query)
                for w in resp.get("workers", []):
                    quarantined[w["workerId"]] = w.get("quarantineUntil")
                token = resp.get("continuationToken")
                if not token:
                    break
                query = {"quarantined": "true", "continuationToken": token}
        except Exception as e:
            logger.warning(f"Failed to fetch quarantined workers: {e}")
        return quarantined

    def _update_quarantine_cache(self, quarantined: Dict[str, Optional[str]]) -> Dict[str, dict]:
        """Return enriched quarantine data, fetching details only for changed/new entries."""
        now_iso = datetime.now(timezone.utc).isoformat()
        cache = self.storage.get_quarantine_cache()

        to_fetch = []
        for wid, until in quarantined.items():
            if wid not in cache or cache[wid]["quarantine_until"] != until:
                wg = self.storage.get_worker_group(wid)
                if wg:
                    to_fetch.append((wid, wg, until))
                else:
                    logger.debug(f"  {wid}: no worker_group, skipping quarantine detail fetch")

        if to_fetch:
            logger.info(f"  fetching quarantine details for {len(to_fetch)} worker(s)...")

            def fetch_one(args):
                wid, wg, until = args
                try:
                    resp = self.tc_worker_manager.getWorker(self.provisioner, self.worker_type, wg, wid)
                    details = resp.get("quarantineDetails", [])
                    if details:
                        latest = details[-1]
                        return wid, {
                            "quarantine_until": until,
                            "reason": latest.get("quarantineInfo", ""),
                            "set_at": latest.get("updatedAt", ""),
                            "client_id": latest.get("clientId", ""),
                        }
                except taskcluster.exceptions.TaskclusterRestFailure as e:
                    if e.status_code != 404:
                        logger.warning(f"  {wid}: failed to fetch quarantine details: {e}")
                except Exception as e:
                    logger.warning(f"  {wid}: failed to fetch quarantine details: {e}")
                return wid, None

            with ThreadPool(min(8, len(to_fetch))) as pool:
                for wid, data in pool.map(fetch_one, to_fetch):
                    if data:
                        self.storage.upsert_quarantine_entry(
                            wid,
                            data["quarantine_until"],
                            data["reason"],
                            data["set_at"],
                            data["client_id"],
                            now_iso,
                        )
                        cache[wid] = {**data, "fetched_at": now_iso}
            self.storage.commit()

        return {
            wid: {
                "quarantine_until": until,
                "reason": cache.get(wid, {}).get("reason", ""),
                "set_at": cache.get(wid, {}).get("set_at", ""),
                "client_id": cache.get(wid, {}).get("client_id", ""),
            }
            for wid, until in quarantined.items()
        }

    def update_report(self):
        """One-shot: init storage, fetch quarantine state, write reports, exit."""
        t0 = time.time()
        logger.info(f"update_report: starting at {datetime.now(timezone.utc).strftime('%H:%M:%S.%f')[:-3]} UTC")
        self._init_db()
        self._update_reports()
        self.storage.close()
        elapsed = time.time() - t0
        logger.info(
            f"update_report: done at {datetime.now(timezone.utc).strftime('%H:%M:%S.%f')[:-3]} UTC ({elapsed:.2f}s)",
        )

    def _backfill_worker_groups(self, live_workers: List[dict]):
        if not self.storage.count_workers_without_group():
            return
        self.storage.backfill_worker_groups(live_workers)

    def render_html(
        self,
        os_label: str = "",
        navigation_html: Optional[str] = None,
        navigation_styles: str = "",
    ) -> str:
        """Return the HTML dashboard string for this pool (does not write to disk).

        The standalone report keeps its own fallback header. Web callers can
        provide the shared Jinja navigation so every interactive page has the
        same menu markup and CSS.
        """
        now = datetime.now(timezone.utc)
        since_1d = (now - timedelta(days=1)).isoformat()
        since_7d = (now - timedelta(days=7)).isoformat()
        since_12h = (now - timedelta(hours=12)).isoformat()
        workers = self._query_workers()
        quarantine_details = self.storage.get_current_quarantine_details()
        quarantined = {
            worker_id: details["quarantine_until"]
            for worker_id, details in quarantine_details.items()
        }
        windowed_sr = self._query_windowed_sr()
        heatmap = self._query_heatmap(since_12h)
        recent_failures = {
            "24h": self._recent_failure_summary(since_1d),
            "7d": self._recent_failure_summary(since_7d),
        }
        recent_outcomes = self.storage.get_recent_task_outcomes(
            (now - timedelta(hours=1)).isoformat(), since_1d,
        )
        turnaround_start = now - timedelta(days=7)
        busy_turnaround = self.storage.get_busy_turnaround(turnaround_start.isoformat(), now.isoformat())
        return self._write_html(
            workers,
            quarantined,
            windowed_sr,
            since_1d,
            heatmap,
            quarantine_details,
            recent_failures=recent_failures,
            recent_outcomes=recent_outcomes,
            busy_turnaround=busy_turnaround,
            os_label=os_label,
            navigation_html=navigation_html,
            navigation_styles=navigation_styles,
        )

    def render_md(self) -> str:
        """Return the Markdown report string for this pool (does not write to disk)."""
        now = datetime.now(timezone.utc)
        since_1d = (now - timedelta(days=1)).isoformat()
        workers = self._query_workers()
        quarantined = self._list_quarantined_workers()
        windowed_sr = self._query_windowed_sr()
        return self._write_md(workers, quarantined, windowed_sr, since_1d)

    def _update_reports(self):
        def _timed(label, fn):
            t = time.time()
            result = fn()
            logger.info(f"  {label}: {time.time() - t:.2f}s")
            return result

        quarantined = _timed("list_quarantined_workers", self._list_quarantined_workers)
        quarantine_details = _timed("update_quarantine_cache", lambda: self._update_quarantine_cache(quarantined))
        self._cached_quarantined = quarantined
        self._cached_quarantine_details = quarantine_details
        self._last_quarantine_refresh = time.time()
        if self.results_dir is None:
            # Web snapshots render the detail page separately. Keep quarantine
            # details current for that page without building discarded reports.
            return

        workers = _timed("query_workers", self._query_workers)
        windowed_sr = _timed("query_windowed_sr", self._query_windowed_sr)
        now = datetime.now(timezone.utc)
        since_1d = (now - timedelta(days=1)).isoformat()
        since_7d = (now - timedelta(days=7)).isoformat()
        since_12h = (now - timedelta(hours=12)).isoformat()
        heatmap = _timed("query_heatmap", lambda: self._query_heatmap(since_12h))
        recent_failures = _timed(
            "query_recent_failures",
            lambda: {"24h": self._recent_failure_summary(since_1d), "7d": self._recent_failure_summary(since_7d)},
        )
        recent_outcomes = _timed(
            "query_recent_outcomes",
            lambda: self.storage.get_recent_task_outcomes(
                (now - timedelta(hours=1)).isoformat(), since_1d,
            ),
        )
        turnaround_start = now - timedelta(days=7)
        busy_turnaround = _timed(
            "query_busy_turnaround",
            lambda: self.storage.get_busy_turnaround(turnaround_start.isoformat(), now.isoformat()),
        )
        md = _timed("write_md", lambda: self._write_md(workers, quarantined, windowed_sr, since_1d))
        html = _timed(
            "write_html",
            lambda: self._write_html(
                workers, quarantined, windowed_sr, since_1d, heatmap, quarantine_details,
                recent_failures=recent_failures,
                recent_outcomes=recent_outcomes,
                busy_turnaround=busy_turnaround,
            ),
        )
        self.results_dir.mkdir(parents=True, exist_ok=True)
        (self.results_dir / "OVERVIEW.md").write_text(md)
        (self.results_dir / "OVERVIEW.html").write_text(html)

    def _write_md(
        self,
        workers: Dict[str, dict],
        quarantined: set = None,
        windowed_sr: Dict[str, dict] = None,
        since_1d: Optional[str] = None,
    ):
        now = datetime.now(timezone.utc)
        total_failures = sum(w.get("failures", 0) for w in workers.values())
        total_successes = sum(w.get("successes", 0) for w in workers.values())

        category_totals: Dict[str, int] = {}
        for w in workers.values():
            for cat, count in w.get("failures_by_category", {}).items():
                category_totals[cat] = category_totals.get(cat, 0) + count
        top_offenders = self._top_offenders_by_category(since_1d) if category_totals else {}

        alerting = {
            wid: w for wid, w in workers.items() if w.get("consecutive_failures", 0) >= CONSECUTIVE_FAILURE_ALERT
        }

        lines = [
            f"# Pool Failure Classifier: {self.provisioner}/{self.worker_type}",
            "",
            "> **Auto-generated by pool_classifier.py — do not edit.**",
            "",
            f"_Generated: {now.strftime('%Y-%m-%d %H:%M:%S UTC')}_",
            "",
        ]

        if self.availability_mode == "listed":
            lines += [
                "**Availability mode: listed.** Utilization treats every Taskcluster-listed, "
                "non-quarantined worker as eligible capacity. Listing does not confirm that a "
                "dormant or physically unhealthy device is live.",
                "",
            ]

        if workers:
            lines.append(
                f"_{total_failures} failures, {total_successes} successes across {len(workers)} observed workers._",
            )
            lines.append("")

        if category_totals:
            lines += ["## Failure Categories", ""]
            for cat, count in sorted(category_totals.items(), key=lambda x: -x[1]):
                lines.append(f"- {cat}: **{count}**")
            lines.append("")

        if alerting:
            lines += ["## Consecutive Failures", ""]
            for wid, w in sorted(alerting.items(), key=lambda x: -x[1].get("consecutive_failures", 0)):
                sr = self._sr_pct(w)
                sr_str = f"{sr:.0%}" if sr is not None else "—"
                if quarantined and wid in quarantined:
                    dur = self._quarantine_duration(quarantined[wid])
                    q_flag = f" 🔒 QUARANTINED ({dur} remaining)" if dur and dur != "expired" else " 🔒 QUARANTINED"
                else:
                    q_flag = ""
                lines.append(
                    f"- **{wid}**: {w['consecutive_failures']} consecutive failures "
                    f"({w.get('last_failure_category', '?')}), "
                    f"SR: {sr_str}, "
                    f"last: {self._fmt_dt(w.get('last_failure'))}{q_flag}",
                )
            lines.append("")

        if workers:

            def _wsr(wid, key):
                if not windowed_sr:
                    return "—"
                d = windowed_sr.get(wid, {})
                sr = self._sr_from_counts(d.get(f"succ_{key}", 0), d.get(f"fail_{key}", 0))
                return f"{sr:.0%}" if sr is not None else "—"

            lines += [
                "## All Workers",
                "",
                "| Worker | SR (1d) | SR (3d) | SR (7d) | SR (all) | Successes | Failures | Top Category | Consec Fails | Last Active |",
                "|--------|---------|---------|---------|----------|-----------|----------|--------------|--------------|-------------|",
            ]
            for wid, w in sorted(workers.items()):
                sr_all = self._sr_pct(w)
                sr_all_str = f"{sr_all:.0%}" if sr_all is not None else "—"
                q_flag = ""
                if quarantined and wid in quarantined:
                    dur = self._quarantine_duration(quarantined[wid])
                    q_flag = f" 🔒 ({dur})" if dur and dur != "expired" else " 🔒"
                lines.append(
                    f"| {wid}{q_flag} | {_wsr(wid, '1d')} | {_wsr(wid, '3d')} | {_wsr(wid, '7d')} | {sr_all_str} | "
                    f"{w.get('successes', 0)} | {w.get('failures', 0)} | "
                    f"{self._top_category(w)} | {w.get('consecutive_failures', 0)} | "
                    f"{self._fmt_dt(w.get('last_active'))} |",
                )
            lines.append("")

        if category_totals:
            lines += ["## Top Offenders", "", "Workers with the most failures in the last day, grouped by category.", ""]
            for cat, count in sorted(category_totals.items(), key=lambda x: -x[1]):
                lines.append(f"### {cat} ({count} total all-time)")
                lines.append("")
                for wid, n in top_offenders.get(cat, []):
                    q_flag = ""
                    if quarantined and wid in quarantined:
                        dur = self._quarantine_duration(quarantined[wid])
                        q_flag = f" 🔒 ({dur})" if dur and dur != "expired" else " 🔒"
                    lines.append(f"- {wid}{q_flag}: {n}")
                lines.append("")

        return "\n".join(lines) + "\n"

    def _write_html(
        self,
        workers: Dict[str, dict],
        quarantined: set = None,
        windowed_sr: Dict[str, dict] = None,
        since_1d: Optional[str] = None,
        heatmap: Dict[str, Dict[int, dict]] = None,
        quarantine_details: Dict[str, dict] = None,
        recent_failures: Optional[Dict[str, Dict[str, dict]]] = None,
        recent_outcomes: Optional[Dict[str, int]] = None,
        busy_turnaround: Dict[str, object] = None,
        os_label: str = "",
        navigation_html: Optional[str] = None,
        navigation_styles: str = "",
    ):
        now = datetime.now(timezone.utc)
        total_failures = sum(w.get("failures", 0) for w in workers.values())
        total_successes = sum(w.get("successes", 0) for w in workers.values())
        oldest_ts = self.storage.oldest_classified_at()
        busy_turnaround = busy_turnaround or {"sample_count": 0, "p50_seconds": None, "p95_seconds": None}
        clipboard_svg = (
            '<svg aria-hidden="true" xmlns="http://www.w3.org/2000/svg" viewBox="0 0 384 512">'
            '<path fill="currentColor" d="M280 64l40 0c35.3 0 64 28.7 64 64l0 320c0 35.3-28.7 64-64 64L64 512'
            "c-35.3 0-64-28.7-64-64L0 128C0 92.7 28.7 64 64 64l40 0 9.6 0C121 27.5 153.3 0 192 0s71 27.5 78.4"
            " 64l9.6 0zM64 112c-8.8 0-16 7.2-16 16l0 320c0 8.8 7.2 16 16 16l256 0c8.8 0 16-7.2 16-16l0-320"
            "c0-8.8-7.2-16-16-16l-16 0 0 24c0 13.3-10.7 24-24 24l-88 0-88 0c-13.3 0-24-10.7-24-24l0-24-16 0"
            'zm128-8a24 24 0 1 0 0-48 24 24 0 1 0 0 48z"></path></svg>'
        )

        def copy_btn(wid: str, label: str = None) -> str:
            link = tc_link(wid, label)
            btn = f'<span class="hm-copy" data-wid="{wid}" title="Copy hostname">{clipboard_svg}</span>'
            return f'<span style="white-space:nowrap">{btn}{link}</span>'

        alerting = {
            wid: w for wid, w in workers.items() if w.get("consecutive_failures", 0) >= CONSECUTIVE_FAILURE_ALERT
        }

        def fmt(iso: Optional[str]) -> str:
            if not iso:
                return ""
            display = iso[:19].replace("T", " ") + " UTC"
            return f'<span class="utc-time" data-utc="{iso}">{display}</span>'

        def _humanize(iso: str) -> str:
            diff = (datetime.now(timezone.utc) - datetime.fromisoformat(iso)).total_seconds()
            if diff < 60:
                return f"{int(diff)}s ago"
            if diff < 3600:
                return f"{int(diff // 60)}m ago"
            if diff < 86400:
                return f"{int(diff // 3600)}h ago"
            if diff < 604800:
                return f"{int(diff // 86400)}d ago"
            if diff < 2592000:
                return f"{int(diff // 604800)}w ago"
            return f"{int(diff // 2592000)}mo ago"

        def fmt_relative(iso: Optional[str]) -> str:
            if not iso:
                return ""
            return f'<span class="relative-time" data-utc="{iso}">{_humanize(iso)}</span>'

        def _humanize_future(iso: str) -> str:
            diff = (datetime.fromisoformat(iso.replace("Z", "+00:00")) - datetime.now(timezone.utc)).total_seconds()
            if diff <= 0:
                return "expired"
            if diff < 60:
                return f"in {int(diff)}s"
            if diff < 3600:
                return f"in {int(diff // 60)}m"
            if diff < 86400:
                return f"in {int(diff // 3600)}h"
            if diff < 604800:
                return f"in {int(diff // 86400)}d"
            if diff < 2592000:
                return f"in {int(diff // 604800)}w"
            return f"in {int(diff // 2592000)}mo"

        def fmt_expires(iso: Optional[str]) -> str:
            if not iso:
                return "—"
            return f'<span class="utc-tooltip" data-utc="{iso}" title="{iso[:19].replace("T", " ")} UTC">{_humanize_future(iso)}</span>'

        def tc_link(wid: str, label: str = None) -> str:
            wg = (workers.get(wid) or {}).get("worker_group")
            if not wg:
                return label or wid
            url = (
                f"https://firefox-ci-tc.services.mozilla.com/provisioners/{self.provisioner}"
                f"/worker-types/{self.worker_type}/workers/{wg}/{wid}?sortBy=started&sortDirection=desc"
            )
            return f'<a href="{url}" target="_blank">{label or wid}</a>'

        def wsr_td(wid: str, key: str) -> str:
            d = (windowed_sr or {}).get(wid, {})
            sr = self._sr_from_counts(d.get(f"succ_{key}", 0), d.get(f"fail_{key}", 0))
            if sr is None:
                return '<td class="">—</td>'
            cls = "ok" if sr >= 0.85 else ("warn" if sr >= 0.5 else "bad")
            return f'<td class="{cls}">{sr:.0%}</td>'

        def sr_class(w: dict) -> str:
            sr = self._sr_pct(w)
            if sr is None:
                return ""
            if sr >= 0.85:
                return "ok"
            if sr >= 0.5:
                return "warn"
            return "bad"

        def sr_str(w: dict) -> str:
            sr = self._sr_pct(w)
            return f"{sr:.0%}" if sr is not None else "—"

        detail_navigation = [navigation_html] if navigation_html else [
            '<header class="site-header">',
            '<a href="/" style="text-decoration:none"><pre style="color:#0ff;line-height:1;margin:0;font-size:1rem">',
            " ⣀⡀ ⢀⡀ ⢀⡀ ⡇   ⢀⣀ ⡇ ⢀⣀ ⢀⣀ ⢀⣀ ⠄ ⣰⡁ ⠄ ⢀⡀ ⡀⣀",
            " ⡧⠜ ⠣⠜ ⠣⠜ ⠣   ⠣⠤ ⠣ ⠣⠼ ⠭⠕ ⠭⠕ ⠇ ⢸  ⠇ ⠣⠭ ⠏ ",
            "</pre></a>",
            f'<span class="site-title"><a href="https://firefox-ci-tc.services.mozilla.com/provisioners/{self.provisioner}/worker-types/{self.worker_type}?sortBy=Last%20Active&sortDirection=desc" target="_blank">{self.provisioner}/{self.worker_type}</a></span>',
            '<details class="global-menu">',
            '  <summary aria-label="Open navigation" title="Navigation"><span class="menu-icon" aria-hidden="true"></span></summary>',
            '  <nav class="menu-popover" aria-label="Global navigation"><a href="/">Overview</a><a href="/patterns">Patterns</a><a href="/pool-discovery">Pool Discovery</a><a href="/api">API</a><a href="/about">About</a></nav>',
            "</details>",
            "</header>",
        ]

        parts = [
            "<!DOCTYPE html>",
            '<html lang="en">',
            "<head>",
            '<meta charset="utf-8">',
            '<meta name="viewport" content="width=device-width, initial-scale=1">',
            '<link rel="icon" href="/static/favicon.svg" type="image/svg+xml">',
            f"<title>Pool Classifier: {self.provisioner}/{self.worker_type}</title>",
            "<style>",
            "  body { font-family: monospace; background: #111; color: #ccc; padding: 1.5rem; }",
            "  h1 { color: #fff; }",
            "  h2 { color: #f90; margin-top: 2rem; }",
            "  p.gen { color: #666; font-size: .85em; margin-bottom: .5rem; }",
            "  .pool-summary-metrics { display:flex; flex-wrap:wrap; gap:.4rem 1.5rem; margin:.75rem 0 0; color:#aaa; font-size:.85em; } .pool-summary-metrics dt, .pool-summary-metrics dd { display:inline; margin:0; } .pool-summary-metrics dt { color:#666; } .pool-summary-metrics dd { color:#ccc; font-weight:bold; }",
            "  .task-outcome-cards { display:grid; grid-template-columns:repeat(2,minmax(0,20rem)); gap:.8rem; margin:.7rem 0 1rem; } .task-outcome-card { border:1px solid #383838; border-radius:5px; background:#1a1a1a; padding:.8rem 1rem; } .task-outcome-window { color:#999; font-size:.85em; margin:0 0 .35rem; } .task-outcome-rate { color:#eee; font-size:1.7rem; font-weight:bold; line-height:1.2; } .task-outcome-rate-label { color:#888; font-size:.8em; margin-left:.35rem; } .task-outcome-bar { display:flex; height:.4rem; margin:.65rem 0; overflow:hidden; border-radius:3px; background:#333; } .task-outcome-bar-success { background:#4b8b78; } .task-outcome-bar-failure { background:#b8874d; } .task-outcome-stats { display:flex; flex-wrap:wrap; gap:.25rem 1rem; margin:0; font-size:.82em; } .task-outcome-stats div { display:flex; gap:.35rem; } .task-outcome-stats dt { color:#888; } .task-outcome-stats dd { margin:0; color:#ccc; } @media (max-width:44rem) { .task-outcome-cards { grid-template-columns:1fr; } }",
            "  .footer { margin: 2rem 0 1rem; color: #555; font-size: .8em; text-align: center; }",
            "  .dashboard-toolbar { display:flex; align-items:center; gap:.75rem 1.5rem; flex-wrap:wrap; margin:1rem 0; }",
            "  .tz-toggle { display:flex; align-items:center; gap:.25rem; flex-wrap:wrap; margin:0 0 0 auto; font-size:.9em; }",
            "  .tz-toggle .label, .tz-toggle .interval { color:#666; } .tz-toggle .label { margin-right:.1rem; } .tz-toggle .interval { margin-left:.1rem; }",
            "  .tz-toggle button { padding:0; border:0; background:transparent; color:#777; cursor:pointer; font:inherit; }",
            "  .tz-toggle button:hover, .tz-toggle button.active { color:#f90; } .tz-toggle .separator { margin:0 .7rem; color:#444; user-select:none; }",
            "  .page-nav { display:flex; align-items:center; gap:0; flex-wrap:wrap; font-size:.9em; }",
            "  .page-nav a { color:#58a6ff; padding:.2rem .45rem; border-radius:3px; }",
            "  .page-nav a:first-child { padding-left:0; }",
            "  .page-nav a:hover { color:#a0c8ff; background:#2a2a2a; text-decoration:none; }",
            "  .page-nav a:visited { color: #58a6ff; }",
            "  .page-nav span.sep { color: #444; user-select: none; }",
            "  @media (max-width:54rem) { .tz-toggle { margin-left:0; } .pool-highlights-grid { grid-template-columns:1fr; } }",
            "  .site-header { display:flex; align-items:last baseline; gap:1.5rem; margin:0 0 1.5rem; }",
            "  .site-title { color:#ccc; font-size:1.1rem; letter-spacing:.02em; }",
            "  .global-menu { position:relative; margin-left:auto; }",
            "  .global-menu summary { display:flex; align-items:center; justify-content:center; width:2.25rem; height:2.25rem; box-sizing:border-box; color:#aaa; border:1px solid #333; border-radius:4px; cursor:pointer; list-style:none; }",
            "  .global-menu summary::-webkit-details-marker { display:none; }",
            "  .global-menu summary:hover, .global-menu[open] summary { color:#0ff; border-color:#0aa; background:#1a1a1a; }",
            "  .menu-icon, .menu-icon::before, .menu-icon::after { display:block; width:1rem; height:2px; background:currentColor; }",
            "  .menu-icon { position:relative; } .menu-icon::before, .menu-icon::after { content:''; position:absolute; left:0; } .menu-icon::before { top:-5px; } .menu-icon::after { top:5px; }",
            "  .menu-popover { position:absolute; z-index:1; top:calc(100% + .4rem); right:0; min-width:10rem; padding:.35rem; background:#1a1a1a; border:1px solid #333; border-radius:4px; box-shadow:0 .5rem 1.5rem #0008; }",
            "  .menu-popover a, .menu-popover .current { display:block; padding:.45rem .6rem; border-radius:3px; }",
            "  .menu-popover a { color:#58a6ff; } .menu-popover a:hover { color:#a0c8ff; background:#2a2a2a; text-decoration:none; } .menu-popover .current { color:#666; cursor:default; }",
            "  table { border-collapse: collapse; width: 100%; margin: 0; }",
            "  th { background: #222; color: #aaa; text-align: left; padding: .4rem .8rem; border-bottom: 1px solid #444; cursor: pointer; user-select: none; }",
            "  th:hover { color: #fff; }",
            "  th[data-sort='asc']::after { content: ' ▲'; color: #f90; }",
            "  th[data-sort='desc']::after { content: ' ▼'; color: #f90; }",
            "  td { padding: .35rem .8rem; border-bottom: 1px solid #2a2a2a; }",
            "  table:not(.hm-grid) tr:hover td { background: #1a1a1a; }",
            "  tr.alert td { background: #2a1a00; }",
            "  .hm-cell:hover { outline: 2px solid #fff; outline-offset: -2px; z-index: 1; position: relative; }",
            "  #hm-tip { position: fixed; background: #222; border: 1px solid #555; border-radius: 5px; padding: .5rem .8rem; font-size: .8em; color: #ccc; pointer-events: none; display: none; z-index: 200; line-height: 1.6; }",
            "  #hm-tip .tip-worker { color: #fff; font-weight: bold; margin-bottom: .2rem; }",
            "  #hm-tip .tip-period { color: #888; font-size: .85em; margin-bottom: .4rem; }",
            "  #hm-tip .tip-ok { color: #4c4; }",
            "  #hm-tip .tip-critical { color: #f44; }",
            "  #hm-tip .tip-high { color: #f90; }",
            "  #hm-tip .tip-low { color: #88a; }",
            "  #hm-tip .tip-unclassified { color: #c86ccd; }",
            "  #hm-tip .tip-dim { color: #888; }",
            "  .ok { color: #4c4; }",
            "  .bad { color: #f44; }",
            "  .warn { color: #f90; }",
            "  ul { margin:0; padding-left:1.5rem; }",
            "  li.bad { color: #f44; margin-bottom: .3rem; }",
            "  .quarantine { color: #f90; font-size: .85em; margin-left: .4em; }",
            "  .reason-trunc { display: inline-block; max-width: 22rem; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; vertical-align: bottom; cursor: default; }",
            "  .recent-failures-table { width:100%; table-layout:auto; font-size:.85em; } .recent-failures-table .failure-severity-col, .recent-failures-table .failure-category-col, .recent-failures-table .failure-count-col { width:1%; } .recent-failures-table th { cursor:default; padding-left:1.25rem; padding-right:1.25rem; } .recent-failures-table td { padding:.35rem 1.25rem; vertical-align:top; } .recent-failures-table .failure-severity, .recent-failures-table .failure-category, .recent-failures-table .failure-counts { white-space:nowrap; } .recent-failures-table .failure-counts { color:#777; } .recent-failures-table .failure-count.active { color:#ccc; font-weight:bold; } .recent-failures-table .failure-workers { color:#aaa; overflow:hidden; } .recent-failures-table [data-recent-failure-workers]:not([hidden]) { display:block; overflow:hidden; white-space:nowrap; } .recent-failure-worker, .recent-failure-more { white-space:nowrap; } .recent-failures-table .unclassified-category { color:#c86ccd; font-weight:bold; } .recent-failures-table [title] { cursor:help; }",
            "  .severity-badge { display:inline-block; padding:.1rem .35rem; border:1px solid; border-radius:3px; font-size:.85em; font-weight:bold; text-transform:uppercase; } .severity-critical { color:#f77; background:#2b1717; border-color:#7a3333; } .severity-high { color:#fb9; background:#2a2116; border-color:#805a2a; } .severity-low { color:#aab; background:#20202a; border-color:#45455a; } .severity-unclassified { color:#d9a0e0; background:#2a1c2b; border-color:#714078; } .severity-other { color:#aaa; background:#222; border-color:#555; }",
            "  a { color: inherit; text-decoration: none; }",
            "  a:visited { color: inherit; }",
            "  a:hover { text-decoration: underline; }",
            "  .hm-wrap { display:grid; grid-template-columns:1fr 1fr; gap:1rem 2rem; margin:0; }",
            "  .hm-block { overflow-x: auto; }",
            "  .hm-grid { border-collapse: collapse; width: auto; margin-bottom: 0; }",
            "  .hm-grid th { background: #1e1e1e; color: #666; padding: .25rem .4rem; font-size: .75em; text-align: center; cursor: default; user-select: none; border: none; }",
            "  .hm-grid th.hm-worker-hdr { text-align: left; color: #aaa; }",
            "  .hm-grid td.hm-worker { padding: .15rem .6rem .15rem 0; font-size: .82em; white-space: nowrap; border: none; }",
            "  .hm-cell { width: 2.2rem; min-width: 2.2rem; height: 1.5rem; padding: 0 !important; border: 2px solid #111 !important; border-radius: 3px; cursor: default; }",
            "  .hm-empty { background: #1c1c1c; }",
            "  .hm-ok { background: #1a4a20; }",
            "  .hm-sev-critical { background: #7a1515; }",
            "  .hm-sev-high { background: #7a4400; }",
            "  .hm-sev-low { background: #2a2a4a; }",
            "  .hm-sev-unclassified { background: #5b245f; }",
            "  .hm-legend { display: flex; gap: 1.5rem; font-size: .8em; color: #aaa; margin: .5rem 0 1.2rem; align-items: center; flex-wrap: wrap; }",
            "  .hm-swatch { display: inline-block; width: .9rem; height: .9rem; margin-right: .35rem; vertical-align: middle; border-radius: 2px; border: 1px solid #333; }",
            "  .hm-copy { cursor: pointer; color: #555; margin-right: .35rem; vertical-align: middle; display: inline-block; line-height: 1; }",
            "  .hm-copy:hover { color: #bbb; }",
            "  .hm-copy.copied { color: #4c4; }",
            "  .hm-copy svg { width: .7rem; height: .7rem; }",
            "  .pool-highlights-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:1.5rem 2rem; margin:2rem 0 0; align-items:start; }",
            "  .pool-highlights-grid > section { min-width:0; } .pool-highlights-grid h2 { margin-top:0; }",
            "  .recent-failures-controls { display:flex; gap:.45rem; margin:0 0 .6rem; } .recent-failures-controls button { border:0; background:transparent; color:#777; cursor:pointer; font:inherit; padding:0; } .recent-failures-controls button:hover, .recent-failures-controls button.active { color:#f90; } .recent-failures-empty { color:#777; }",
            "  .availability-note { max-width:80rem; margin:.75rem 0 0; color:#777; font-size:.85em; line-height:1.45; }",
            "  .footnote-ref, .footnote-ref:visited, .footnote-marker { color:#f90; } .footnote-ref { font-size:.75em; margin-left:.1em; vertical-align:super; }",
            "  .util-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(190px,1fr)); gap:.8rem; max-width:80rem; }",
            "  .util-card { border:1px solid #444; border-radius:4px; background:#1a1a1a; padding:.8rem; min-height:7rem; }",
            "  .util-card.complete { border-color:#554070; box-shadow:inset 3px 0 #4c1d95; } .util-card.partial { border-color:#8a5a16; box-shadow:inset 3px 0 #d48718; } .util-card.incomplete { color:#999; } .util-card.incomplete h3 { color:#aaa; }",
            "  .util-card h3 { margin:0 0 .5rem; color:#ddd; } .util-card p { margin:.25rem 0; } .util-detail { color:#aaa; font-size:.85em; }",
            "  .util-timeline-controls { display:flex; align-items:center; gap:.45rem; margin:1.2rem 0 .45rem; font-size:.85em; color:#aaa; }",
            "  .util-timeline-controls button { border:0; background:transparent; color:#777; cursor:pointer; font:inherit; padding:0; } .util-timeline-controls button:hover, .util-timeline-controls button.active { color:#f90; }",
            "  .util-timeline-wrap { max-width:80rem; overflow-x:auto; } .util-timeline { display:grid; gap:3px; min-width:36rem; }",
            "  .util-hour { height:2.1rem; border:0; border-radius:2px; padding:0; cursor:default; outline:1px solid #111; } .util-hour:hover { filter:brightness(1.15); }",
            "  .util-hour-usage { background:#16111d; }",
            "  .util-hour-incomplete { background:repeating-linear-gradient(135deg,#303030 0,#303030 4px,#202020 4px,#202020 8px); } .util-hour-partial { outline:2px dashed #d48718; outline-offset:-2px; } .util-hour-collection-interruption { outline:3px double #d946ef; outline-offset:-3px; } .util-hour-unavailable { background:#6b1d1d; } .util-hour-error { background:#555; }",
            "  .util-timeline-legend { display:flex; gap:1rem; flex-wrap:wrap; margin:.45rem 0 1.2rem; color:#888; font-size:.8em; }",
            "  .lag-chart-wrap { width:100%; max-width:80rem; overflow-x:auto; border:1px solid #333; background:#161616; padding:.5rem; box-sizing:border-box; } .lag-chart { width:100%; min-width:42rem; height:12rem; display:block; } .lag-chart .lag-linked-hover { stroke:#fff; stroke-width:3; filter:drop-shadow(0 0 3px #fff); } .lag-chart rect.lag-linked-hover { fill:#ddd; } .lag-compact { color:#888; font-size:.85em; margin:.5rem 0; }",
            "  .lag-legend { display:flex; gap:1rem; flex-wrap:wrap; margin:.45rem 0; color:#888; font-size:.8em; } .lag-line { display:inline-block; width:1.5rem; border-top:2px solid; vertical-align:middle; margin-right:.3rem; }",
            "  .source-summary { display:flex; flex-wrap:wrap; align-items:baseline; gap:.35rem; } .source-controls { display:inline-flex; gap:.15rem; } .source-controls button { border:0; background:transparent; color:#777; cursor:pointer; font:inherit; padding:0 .25rem; } .source-controls button.active { color:#f90; } .source-chart { display:grid; grid-template-columns:3rem minmax(0,1fr); height:12rem; max-width:80rem; padding:.5rem; border:1px solid #333; background:#161616; } .source-axis, .source-plot { position:relative; min-height:0; } .source-axis-label { position:absolute; right:.45rem; color:#999; font-size:.75em; font-variant-numeric:tabular-nums; transform:translateY(50%); } .source-grid { position:absolute; inset:0; pointer-events:none; } .source-gridline { position:absolute; right:0; left:0; border-top:1px solid #303030; } .source-bars { display:flex; align-items:end; gap:.35rem; height:100%; } .source-day { flex:1; height:100%; display:flex; flex-direction:column-reverse; min-width:1rem; position:relative; z-index:1; } .source-segment { min-height:1px; cursor:default; outline:1px solid transparent; outline-offset:-1px; transition:filter .12s, outline-color .12s, box-shadow .12s; } .source-segment:hover, .source-segment:focus-visible { position:relative; z-index:1; outline:2px solid #fff; filter:brightness(1.25); box-shadow:inset 0 0 0 1px #161616, 0 0 4px #fff; } ",
            "  .lag-heatmap-wrap { overflow-x:auto; max-width:80rem; } .lag-heatmap { display:grid; grid-template-columns:1.75rem repeat(24, minmax(1.35rem, 1fr)); gap:3px; min-width:42rem; margin-top:.6rem; }",
            "  .lag-hm-label { color:#777; font-size:.72em; text-align:center; } .lag-hm-day { text-align:left; padding-right:.2rem; align-self:center; } .lag-hm-cell { height:1rem; border:0; border-radius:2px; cursor:default; outline:1px solid #111; } .lag-hm-cell.insufficient { background:repeating-linear-gradient(135deg,#333 0,#333 4px,#222 4px,#222 8px) !important; } .lag-hm-cell:hover { filter:brightness(1.25); outline-color:#aaa; } .lag-hm-cell.lag-linked-hover { box-shadow:inset 0 0 0 2px #fff; filter:brightness(1.35); position:relative; z-index:1; }",
            navigation_styles,
            "</style>",
            '<style id="pool-dashboard-styles">',
            POOL_DASHBOARD_STYLES.read_text(encoding="utf-8"),
            "</style>",
            "</head>",
            '<body class="pool-detail">',
            *detail_navigation,
        ]

        summary_url = f"/api/v1/pools/{self.provisioner}/{self.worker_type}/utilization/summary"
        timeline_url = f"/api/v1/pools/{self.provisioner}/{self.worker_type}/utilization"
        coverage_breaks_url = f"/api/v1/pools/{self.provisioner}/{self.worker_type}/coverage-breaks"
        start_lag_visualization_url = f"/api/v1/pools/{self.provisioner}/{self.worker_type}/observed-start-lag/visualization"
        job_sources_url = f"/api/v1/pools/{self.provisioner}/{self.worker_type}/job-sources"
        job_families_url = f"/api/v1/pools/{self.provisioner}/{self.worker_type}/job-families"
        guide_url = f"/pools/{self.provisioner}/{self.worker_type}/utilization-api-guide"

        pool_summary = []
        if workers:
            total_tasks = total_failures + total_successes
            sr_pct = f"{100 * total_successes / total_tasks:.1f}%" if total_tasks else "—"
            window_str = f"Last {_humanize(oldest_ts).removesuffix(' ago')}" if oldest_ts else "Observed period"
            worker_os = {"android": "Android", "macos": "macOS", "windows": "Windows", "linux": "Linux"}.get(os_label, os_label)
            worker_label = f"{worker_os} workers" if worker_os else "workers"
            pool_summary.append(
                '<section class="pool-summary" aria-labelledby="summary-heading">'
                '<h2 id="summary-heading"><a href="#summary-heading">Summary</a></h2>'
                '<dl class="pool-summary-metrics">'
                f'<div><dt>Period:</dt> <dd>{window_str}</dd></div>'
                f'<div><dt>Completed:</dt> <dd>{total_tasks:,}</dd></div>'
                f'<div><dt>Success rate:</dt> <dd>{sr_pct}</dd></div>'
                f'<div><dt>Observed workers:</dt> <dd>{len(workers):,} {worker_label}</dd></div>'
                '</dl>'
                '</section>',
            )

        parts += [
            '<div class="dashboard-toolbar">',
            '<nav class="page-nav">',
            '  <a href="#summary-heading">Summary</a><span class="sep">|</span>',
            '  <a href="#s-start-lag">Start Lag</a><span class="sep">|</span>',
            '  <a href="#s-utilization">Utilization</a><span class="sep">|</span>',
            '  <a href="#s-job-families">Jobs by Suite</a><span class="sep">|</span>',
            '  <a href="#s-job-sources">Task Source</a><span class="sep">|</span>',
            '  <a href="#s-device-turnaround">Device Turnaround</a><span class="sep">|</span>',
            '  <a href="#s-attention">Alerting Workers</a><span class="sep">|</span>',
            '  <a href="#s-quarantined">Quarantined</a><span class="sep">|</span>',
            '  <a href="#s-heatmap">Worker Activity</a><span class="sep">|</span>',
            '  <a href="#s-recent-failures">Recent Failures</a><span class="sep">|</span>',
            *(['  <a href="#s-task-outcomes">Task Outcomes</a><span class="sep">|</span>'] if recent_outcomes is not None else []),
            '  <a href="#s-all">All Workers</a>',
            "</nav>",
            '<div class="tz-toggle" aria-label="Display controls">',
            '  <span class="label">Time:</span>',
            '  <button type="button" class="active" data-timezone="local" aria-pressed="true">[Local]</button>',
            '  <button type="button" data-timezone="utc" aria-pressed="false">[UTC]</button>',
            '  <span class="separator" aria-hidden="true">|</span>',
            '  <span class="label">Refresh:</span>',
            '  <button type="button" data-autorefresh="on" aria-pressed="true">[On]</button>',
            '  <button type="button" data-autorefresh="off" aria-pressed="false">[Off]</button>',
            '  <span class="interval">5m</span>',
            "</div>",
            "</div>",
        ]
        parts += pool_summary

        capacity_note_ref = (
            '<a class="footnote-ref" href="#utilization-capacity-note" aria-label="See capacity method note">*</a>'
            if self.availability_mode == "listed"
            else ""
        )
        turnaround_samples = int(busy_turnaround["sample_count"])
        turnaround_minimum = int(busy_turnaround.get("minimum_samples", 0))
        if turnaround_samples:
            turnaround_quality = "" if busy_turnaround.get("available") else " Preliminary"
            turnaround_card = (
                '<article class="util-card complete">'
                f'<h3>Last 7 days{turnaround_quality}</h3>'
                f'<p><strong>{human_delta(busy_turnaround["p50_seconds"])} median</strong></p>'
                f'<p class="util-detail">p95: {human_delta(busy_turnaround["p95_seconds"])}<br>'
                f'Observed handoffs: {turnaround_samples:,}'
                + (
                    f'<br>Preliminary until {turnaround_minimum:,} handoffs.'
                    if not busy_turnaround.get("available") else ""
                )
                + '</p></article>'
            )
        else:
            turnaround_card = (
                '<article class="util-card incomplete"><h3>Last 7 days</h3>'
                '<p>Not enough observed handoffs</p>'
                '<p class="util-detail">No consecutive busy-device task pairs were recorded.</p></article>'
            )
        parts += [
            '<h2 id="s-start-lag"><a href="#s-start-lag">Start Lag</a></h2>',
            '<p class="gen">Observed scheduled-to-start time for terminal task runs. This excludes jobs that never started, so it is not a queue total, drop rate, or pool-health verdict.</p>',
            '<p id="lag-freshness" class="gen">Loading observed start lag…</p>',
            '<div class="lag-legend"><span><span class="lag-line" style="border-color:#5dd"></span>p50</span><span><span class="lag-line" style="border-color:#f90"></span>p95</span><span><span class="lag-line" style="border-color:#f44;border-top-style:dashed"></span>SLO</span><span>bars: sample count</span></div>',
            '<div id="lag-chart-wrap" class="lag-chart-wrap"><svg id="lag-chart" class="lag-chart" viewBox="0 0 960 240" role="img" aria-label="Hourly observed start lag p50 and p95 trend. Use the arrow keys to inspect hours."></svg></div>',
            '<p class="gen">UTC weekday/hour p95. Outlined cells exceed the SLO. Striped cells have fewer than five observations.</p>',
            '<div id="lag-heatmap-wrap" class="lag-heatmap-wrap"><div id="lag-heatmap" class="lag-heatmap"></div></div>',
            '<h2 id="s-utilization"><a href="#s-utilization">Utilization</a></h2>',
            f'<p class="gen">Duration-weighted task time versus available worker capacity{capacity_note_ref}. <a href="{guide_url}">API guide</a></p>',
            '<p id="util-freshness" class="gen">Loading utilization…</p>',
            '<div id="util-cards" class="util-grid"></div>',
            '<div class="util-timeline-controls"><span>Hourly timeline:</span><button type="button" data-hours="24">[24h]</button><button type="button" data-hours="48">[48h]</button></div>',
            '<div class="util-timeline-legend">'
            '<span><span class="hm-swatch util-scale"></span>0% to 100% utilization</span>'
            '<span><span class="hm-swatch util-hour-partial"></span>Dashed outline: partial coverage</span>'
            '<span><span class="hm-swatch util-hour-collection-interruption"></span>Double outline: collection interruption</span>'
            '<span><span class="hm-swatch util-hour-incomplete"></span>Striped: no data</span>'
            '<span><span class="hm-swatch util-hour-unavailable"></span>No available capacity</span></div>',
            '<div class="util-timeline-wrap"><div id="util-timeline" class="util-timeline"></div></div>',
            *(
                ['<p id="utilization-capacity-note" class="availability-note"><span class="footnote-marker" aria-hidden="true">*</span> <strong>Availability mode: listed.</strong> Rather than requiring a worker to have contacted Taskcluster recently, utilization treats every non-quarantined worker still listed by Taskcluster as eligible capacity. The Taskcluster listing does not confirm that the device is live or ready.</p>']
                if self.availability_mode == "listed"
                else []
            ),
            f'<section id="job-families" aria-labelledby="s-job-families" data-endpoint="{escape(job_families_url, quote=True)}">',
            '<h2 id="s-job-families"><a href="#s-job-families">Jobs by Suite</a></h2>',
            '<div class="source-controls" role="group" aria-label="Jobs by Suite period">'
            '<button type="button" aria-pressed="false" data-range="3h">[3h]</button>'
            '<button type="button" aria-pressed="false" data-range="12h">[12h]</button>'
            '<button type="button" class="active" aria-pressed="true" data-range="24h">[24h]</button>'
            '<button type="button" aria-pressed="false" data-range="3d">[3d]</button>'
            '<button type="button" aria-pressed="false" data-range="7d">[7d]</button></div>',
            '<p class="gen" role="status">Loading jobs by suite…</p>',
            '<div data-suite-explorer hidden></div></section>',
            '<script defer src="/static/job-families.js?v=5"></script>',
            '<h2 id="s-job-sources"><a href="#s-job-sources">Task Source</a></h2>',
            '<p class="gen">Terminal task runs grouped by the Taskcluster project tag or an explicit reviewed source mapping.</p>',
            '<p class="source-summary gen"><span id="source-freshness">Loading job sources…</span><span aria-hidden="true">·</span><span class="source-controls" role="group" aria-label="Task Source range"><button type="button" class="active" data-source-days="7">[7d]</button><button type="button" data-source-days="14">[14d]</button></span></p><div id="source-chart" class="source-chart" role="group" aria-label="Daily job volume by source"></div>',
            '<div class="pool-highlights-grid">',
            '<section aria-labelledby="s-device-turnaround">',
            '<h2 id="s-device-turnaround"><a href="#s-device-turnaround">Device Turnaround</a></h2>',
            '<p class="gen">Observed time from one task resolving to the next already-scheduled task starting on the same device. It includes all between-task overhead—cleanup, reset, maintenance, readiness, and dispatch—but excludes ordinary idle periods without a next scheduled task.</p>',
            f'<div class="util-grid">{turnaround_card}</div>',
            '</section>',
        ]

        if alerting:
            parts += [
                '<section aria-labelledby="s-attention">',
                '<h2 id="s-attention"><a href="#s-attention">Alerting Workers</a></h2>',
                f'<p class="gen">Workers with at least {CONSECUTIVE_FAILURE_ALERT} consecutive failures.</p>',
                "<ul>",
            ]
            for wid, w in sorted(alerting.items(), key=lambda x: -x[1].get("consecutive_failures", 0)):
                sr_display = f'<span class="{sr_class(w)}">{sr_str(w)}</span>'
                if quarantined and wid in quarantined:
                    dur = self._quarantine_duration(quarantined[wid])
                    dur_str = f" ({dur} remaining)" if dur and dur != "expired" else ""
                    q_badge = f' <span class="quarantine">&#x1F512; quarantined{dur_str}</span>'
                else:
                    q_badge = ""
                last_iso = w.get("last_failure")
                last_age = (
                    (datetime.now(timezone.utc) - datetime.fromisoformat(last_iso)).total_seconds() if last_iso else 0
                )
                if last_age > 7 * 86400:
                    last_style = ' class="muted"'
                elif last_age > 3 * 86400:
                    last_style = ' style="color:#ccc"'
                else:
                    last_style = ""
                parts.append(
                    f'  <li class="bad"><strong>{tc_link(wid)}</strong>: '
                    f'<span class="failure-streak">{w["consecutive_failures"]} consecutive failures</span> '
                    f"({w.get('last_failure_category', '?')}) — SR: {sr_display} — "
                    f"<span{last_style}>last: {fmt_relative(last_iso)}</span>{q_badge}</li>",
                )
            parts += ["</ul>", "</section>"]

        parts.append("</div>")

        if quarantine_details:
            quarantine_count = len(quarantine_details)
            quarantine_label = "worker" if quarantine_count == 1 else "workers"
            snapshot_at = max(
                (details.get("observed_at") for details in quarantine_details.values() if details.get("observed_at")),
                default=None,
            )
            snapshot_note = f" Snapshot: {fmt(snapshot_at)}." if snapshot_at else ""
            parts += [
                '<h2 id="s-quarantined"><a href="#s-quarantined">Quarantined Workers</a></h2>',
                f'<p class="gen">{quarantine_count} {quarantine_label} currently quarantined.{snapshot_note}</p>',
                "<table>",
                "  <thead><tr>",
                "    <th>Worker</th><th>Reason</th><th>Set By</th><th>Set</th>"
                "<th>Expires</th><th>Remaining</th><th>Consec Fails</th><th>Top Category</th>",
                "  </tr></thead>",
                "  <tbody>",
            ]
            for wid, qd in sorted(quarantine_details.items()):
                w = workers.get(wid, {})
                consec = w.get("consecutive_failures", 0)
                consec_class = (
                    ' class="bad"' if consec >= CONSECUTIVE_FAILURE_ALERT else (' class="warn"' if consec > 0 else "")
                )
                reason = qd.get("reason", "")
                set_at = qd.get("set_at", "")
                client_id = qd.get("client_id", "")
                until = qd.get("quarantine_until", "")
                try:
                    set_by = client_id.split("|")[2] if client_id else "?"
                except IndexError:
                    set_by = client_id or "?"
                remaining = self._quarantine_duration(until)
                remaining_class = (
                    ' class="warn"'
                    if remaining and remaining != "expired"
                    else ' class="bad"'
                    if remaining == "expired"
                    else ""
                )
                remaining_inner = f'<span data-utc="{until}">{remaining}</span>' if until else (remaining or "—")
                parts.append(
                    f"  <tr>"
                    f"<td>{copy_btn(wid)}</td>"
                    f'<td><span class="reason-trunc" title="{reason}">{reason}</span></td>'
                    f"<td>{set_by}</td>"
                    f"<td>{fmt_relative(set_at) if set_at else '—'}</td>"
                    f"<td>{fmt_expires(until)}</td>"
                    f"<td{remaining_class}>{remaining_inner}</td>"
                    f"<td{consec_class}>{consec}</td>"
                    f"<td>{self._top_category(w)}</td>"
                    "</tr>",
                )
            parts += ["  </tbody>", "</table>"]

        if heatmap:
            hour_period = ["< 1h ago"] + [f"{i}–{i + 1}h ago" for i in range(1, 12)]

            def hm_cell(data: Optional[dict], h: int) -> str:
                period = hour_period[h]
                if not data:
                    info = json.dumps({"period": period, "ok": 0, "critical": 0, "high": 0, "low": 0, "unclassified": 0, "cats": {}})
                    return f"<td class=\"hm-cell hm-empty\" data-info='{info}'></td>"
                s, critical, high, low = data["s"], data["critical"], data["high"], data["low"]
                unclassified = data.get("unclassified", 0)
                if critical:
                    cls = "hm-sev-critical"
                elif high:
                    cls = "hm-sev-high"
                elif low:
                    cls = "hm-sev-low"
                elif unclassified:
                    cls = "hm-sev-unclassified"
                else:
                    cls = "hm-ok"
                info = json.dumps(
                    {
                        "period": period,
                        "ok": s,
                        "critical": critical,
                        "high": high,
                        "low": low,
                        "unclassified": unclassified,
                        "cats": data.get("cats", {}),
                    },
                )
                return f"<td class=\"hm-cell {cls}\" data-info='{info}'></td>"

            # sort workers: highest-severity failures first, then alpha
            def hm_sort_key(wid):
                hours = heatmap[wid]
                bad = sum(h["critical"] * 2 + h["high"] + h.get("unclassified", 0) for h in hours.values())
                return (-bad, wid)

            hour_labels = ["&lt;1h", "1h", "2h", "3h", "4h", "5h", "6h", "7h", "8h", "9h", "10h", "11h"]
            hm_header = "".join(f"<th>{hour_labels[i]}</th>" for i in range(12))

            sorted_wids = sorted(heatmap.keys(), key=hm_sort_key)
            mid = (len(sorted_wids) + 1) // 2
            halves = [sorted_wids[:mid], sorted_wids[mid:]]

            def hm_table(wids):
                rows = ""
                for wid in wids:
                    q_icon = ' <span class="quarantine">&#x1F512;</span>' if quarantined and wid in quarantined else ""
                    cells = "".join(hm_cell(heatmap[wid].get(h), h) for h in range(12))
                    rows += f'<tr data-wid="{wid}"><td class="hm-worker">{copy_btn(wid)}{q_icon}</td>{cells}</tr>'
                return (
                    f'<div class="hm-block"><table class="hm-grid not-sortable">'
                    f'<thead><tr><th class="hm-worker-hdr">Worker</th>{hm_header}</tr></thead>'
                    f"<tbody>{rows}</tbody></table></div>"
                )

            parts += [
                '<h2 id="s-heatmap"><a href="#s-heatmap">Worker Activity</a></h2>',
                '<p class="gen">Only hosts with activity in the last 12 hours are shown. Workers are ordered by recent failure severity (critical counts twice), then hostname.</p>',
                '<div class="hm-legend">',
                '  <span><span class="hm-swatch hm-ok"></span>success</span>',
                '  <span><span class="hm-swatch hm-sev-critical"></span>critical</span>',
                '  <span><span class="hm-swatch hm-sev-high"></span>high</span>',
                '  <span><span class="hm-swatch hm-sev-low"></span>low</span>',
                '  <span><span class="hm-swatch hm-sev-unclassified"></span>unclassified</span>',
                '  <span><span class="hm-swatch hm-empty"></span>no activity</span>',
                "</div>",
                '<div class="hm-wrap">',
                hm_table(halves[0]),
                hm_table(halves[1]),
                "</div>",
            ]

        if recent_failures is not None:
            recent_24h = recent_failures.get("24h", {})
            recent_7d = recent_failures.get("7d", {})
            categories = set(recent_24h) | set(recent_7d)
            parts += [
                '<section aria-labelledby="s-recent-failures">',
                '<h2 id="s-recent-failures"><a href="#s-recent-failures">Recent Failures</a></h2>',
                '<p class="gen">Failure categories sorted by operational severity, then count, with the most affected workers in the selected reporting window.</p>',
                '<div class="recent-failures-controls" aria-label="Recent failures reporting window">',
                '<button type="button" class="active" data-recent-failures-window="24h" aria-pressed="true">[24h]</button>',
                '<button type="button" data-recent-failures-window="7d" aria-pressed="false">[7d]</button>',
                '</div>',
                '<table class="recent-failures-table not-sortable">',
                '<colgroup><col class="failure-severity-col"><col class="failure-category-col"><col class="failure-count-col"><col></colgroup>',
                '<thead><tr><th>Severity</th><th>Category</th><th>Failures</th><th>Top affected workers</th></tr></thead>',
                '<tbody id="recent-failures-list">',
            ]
            severity_rank = {"critical": 0, "high": 1, "low": 2, "unclassified": 3, "other": 4}

            def recent_failure_severity(category: str) -> str:
                return severity_of(category) or ("unclassified" if category == "unclassified" else "other")

            for cat in sorted(categories, key=lambda c: (severity_rank[recent_failure_severity(c)], -recent_24h.get(c, {}).get("total", 0), c)):
                count_24h = recent_24h.get(cat, {}).get("total", 0)
                count_7d = recent_7d.get(cat, {}).get("total", 0)
                severity = recent_failure_severity(cat)
                category_label = cat
                if cat == "unclassified":
                    category_label = f'<a class="unclassified-category" href="/pools/{self.provisioner}/{self.worker_type}/unclassified">{cat}</a>'
                parts.append(
                    f'<tr class="recent-failure" data-category="{cat}" data-severity-rank="{severity_rank[severity]}" data-failure-count24h="{count_24h}" '
                    f'data-failure-count7d="{count_7d}">'
                    f'<td class="failure-severity"><span class="severity-badge severity-{severity}">{severity}</span></td>'
                    f'<td class="failure-category">{category_label}</td>'
                    f'<td class="failure-counts"><span class="failure-count" data-failure-count-window="24h">{count_24h} in 24h</span> &middot; '
                    f'<span class="failure-count" data-failure-count-window="7d">{count_7d} in 7d</span></td><td class="failure-workers">',
                )
                for window, summary in (("24h", recent_24h.get(cat, {})), ("7d", recent_7d.get(cat, {}))):
                    offenders = summary.get("offenders", [])
                    parts.append(f'<span data-recent-failure-workers="{window}">')
                    for index, (wid, n) in enumerate(offenders):
                        q_badge = ""
                        if quarantined and wid in quarantined:
                            dur = self._quarantine_duration(quarantined[wid])
                            dur_str = f" ({dur})" if dur and dur != "expired" else ""
                            q_badge = f' <span class="quarantine">&#x1F512;{dur_str}</span>'
                        separator = " &middot; " if index else ""
                        worker_label = f"{wid}: {n}"
                        parts.append(
                            f'<span class="recent-failure-worker" data-worker-summary="{escape(worker_label, quote=True)}">'
                            f'{separator}{tc_link(wid)}{q_badge}: {n}</span>',
                        )
                    parts.append('<span class="recent-failure-more" hidden></span></span>')
                parts.append("</td></tr>")
            parts += [
                '</tbody></table>',
                '<p id="recent-failures-empty" class="recent-failures-empty" hidden>No failures in the selected reporting window.</p>',
                '</section>',
            ]

        if recent_outcomes is not None:
            live_hosts = recent_outcomes["live_hosts"]
            parts += [
                '<section aria-labelledby="s-task-outcomes">',
                '<h2 id="s-task-outcomes"><a href="#s-task-outcomes">Recent Task Outcomes</a></h2>',
                '<div class="task-outcome-cards">',
            ]
            for window, label in (("1h", "Last hour"), ("24h", "Last 24 hours")):
                successes = recent_outcomes[f"ok_{window}"]
                errors = recent_outcomes[f"err_{window}"]
                total = successes + errors
                success_share = 100 * successes / total if total else 0
                success_pct = f"{success_share:.1f}%" if total else "—"
                errors_per_host = f"{errors / live_hosts:.2f}" if live_hosts else "—"
                parts += [
                    '<article class="task-outcome-card">',
                    f'<p class="task-outcome-window">{label}</p>',
                    f'<div><span class="task-outcome-rate">{success_pct}</span>'
                    '<span class="task-outcome-rate-label">task success</span></div>',
                    '<div class="task-outcome-bar" aria-hidden="true">'
                    f'<span class="task-outcome-bar-success" style="width:{success_share:.1f}%"></span>'
                    f'<span class="task-outcome-bar-failure" style="width:{100 - success_share if total else 0:.1f}%"></span>'
                    '</div>',
                    '<dl class="task-outcome-stats">',
                    f'<div><dt>Completed</dt><dd>{successes:,}</dd></div>',
                    f'<div><dt>Failed/exception</dt><dd>{errors:,}</dd></div>',
                    f'<div><dt>Err/live host</dt><dd>{errors_per_host}</dd></div>',
                    '</dl></article>',
                ]
            parts += [
                '</div>',
                '<p class="gen">Failures can include product and test outcomes. '
                f'Err/live host uses the current {live_hosts} live hosts, not historical capacity.</p>',
                '</section>',
            ]

        total_w = len(workers)
        quarantined_w = len(quarantined or {})
        parts += [
            '<h2 id="s-all"><a href="#s-all">All Workers</a></h2>',
            f'<p class="gen">{total_w} tracked workers &middot; {quarantined_w} currently quarantined. '
            'Tracked workers have recorded task history; this is not a liveness or readiness check.</p>',
            "<table>",
            "  <thead><tr>",
            "    <th>Worker</th><th>SR (1d)</th><th>SR (3d)</th><th>SR (7d)</th><th>SR (all)</th>"
            "<th>Successes</th><th>Failures</th><th>Top Category</th><th>Consec Fails</th><th>Last Active</th>",
            "  </tr></thead>",
            "  <tbody>",
        ]

        for wid, w in sorted(workers.items(), key=lambda item: _natural_sort_key(item[0])):
            consec = w.get("consecutive_failures", 0)
            row_class = ' class="alert"' if consec >= CONSECUTIVE_FAILURE_ALERT else ""
            consec_class = (
                ' class="bad"' if consec >= CONSECUTIVE_FAILURE_ALERT else (' class="warn"' if consec > 0 else "")
            )
            failures = w.get("failures", 0)
            fail_class = ' class="bad"' if failures > 0 else ""
            q_cell = ""
            if quarantined and wid in quarantined:
                dur = self._quarantine_duration(quarantined[wid])
                dur_str = f" ({dur})" if dur and dur != "expired" else ""
                q_cell = f' <span class="quarantine">&#x1F512;{dur_str}</span>'
            wid_cell = f"{tc_link(wid)}{q_cell}"
            parts.append(
                f"  <tr{row_class}>"
                f"<td>{wid_cell}</td>"
                f"{wsr_td(wid, '1d')}{wsr_td(wid, '3d')}{wsr_td(wid, '7d')}"
                f'<td class="{sr_class(w)}">{sr_str(w)}</td>'
                f'<td class="ok">{w.get("successes", 0)}</td>'
                f"<td{fail_class}>{failures}</td>"
                f"<td>{self._top_category(w)}</td>"
                f"<td{consec_class}>{consec}</td>"
                f"<td>{fmt(w.get('last_active'))}</td>"
                "</tr>",
            )

        parts += ["  </tbody>", "</table>"]

        hm_sev_map = {cat: sev for sev in ("critical", "high", "low") for cat in categories_by_severity(sev)}
        hm_sev_map["unclassified"] = "unclassified"
        parts += [
            '<div id="hm-tip"></div>',
            "<script>",
            f"  const HM_SEV = {json.dumps(hm_sev_map)};",
            "  const SEV_ORDER = {critical: 0, high: 1, low: 2, unclassified: 3};",
            "  const SEV_CLASS = {critical: 'tip-critical', high: 'tip-high', low: 'tip-low', unclassified: 'tip-unclassified'};",
            "  const SEV_ICON  = {critical: '✗', high: '⚠', low: '•', unclassified: '?'};",
            "  // Heatmap hover card",
            f"  const UTIL_SUMMARY_URL = {json.dumps(summary_url)};",
            f"  const UTIL_TIMELINE_URL = {json.dumps(timeline_url)};",
            f"  const COVERAGE_BREAKS_URL = {json.dumps(coverage_breaks_url)};",
            f"  const START_LAG_VISUALIZATION_URL = {json.dumps(start_lag_visualization_url)};",
            f"  const JOB_SOURCES_URL = {json.dumps(job_sources_url)};",
            "  const utilCards = document.getElementById('util-cards');",
            "  const utilFreshness = document.getElementById('util-freshness');",
            "  const utilTimeline = document.getElementById('util-timeline');",
            "  const utilTimelineButtons = [...document.querySelectorAll('.util-timeline-controls button')];",
            "  const UTIL_TIMELINE_KEY = 'pc-utilization-timeline-hours'; let utilTimelineHours = 24; let utilDataThrough = null; let timezoneMode = 'local';",
            "  try { const saved = Number(localStorage.getItem(UTIL_TIMELINE_KEY)); if (saved === 24 || saved === 48) utilTimelineHours = saved; } catch (_) {}",
            "  const esc = value => String(value).replace(/[&<>\"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','\"':'&quot;',\"'\":'&#39;'}[c]));",
            "  const lagFreshness = document.getElementById('lag-freshness'), lagChart = document.getElementById('lag-chart'), lagChartWrap = document.getElementById('lag-chart-wrap'), lagHeatmap = document.getElementById('lag-heatmap'), lagHeatmapWrap = document.getElementById('lag-heatmap-wrap'); let startLagData = null;",
            "  const chartTooltipReady = import('/static/chart-tooltip.js').catch(() => null);",
            "  const sourceMarks = new WeakSet();",
            "  const sourceChart=document.getElementById('source-chart'), sourceFreshness=document.getElementById('source-freshness'), sourceButtons=[...document.querySelectorAll('[data-source-days]')];",
            "  const SOURCE_DAYS_KEY='pc-task-source-days';",
            "  let sourceDays=7;",
            "  try { const saved=Number(localStorage.getItem(SOURCE_DAYS_KEY)); if(saved===7||saved===14)sourceDays=saved; } catch (_) {}",
            "  sourceButtons.forEach(b=>b.classList.toggle('active',Number(b.dataset.sourceDays)===sourceDays));",
            "  const SOURCE_COLORS=['#8bc9fa','#79aaa0','#738fb5','#ad9cc7','#a5b5be','#5778a0','#a0becf','#527d77','#8175a0','#648d9a','#c0bfd0','#69738a'];",
            "  const sourceColor=(source,index)=>source==='unknown'?'#65717b':SOURCE_COLORS[index%SOURCE_COLORS.length];",
            "  const fmtSourcePct=(tasks,total)=>total?`${(100*tasks/total).toFixed(1)}%`:'0.0%';",
            "  function loadSources() {",
            "    const daysRequested=sourceDays;",
            "    fetch(`${JOB_SOURCES_URL}?days=${daysRequested}`).then(r=>r.ok?r.json():Promise.reject(new Error(`HTTP ${r.status}`))).then(data=>{",
            "      if(daysRequested!==sourceDays)return;",
            "      const sources=[...new Set(data.buckets.map(b=>b.source))].sort(), sourceColors=new Map(sources.map((s,index)=>[s,sourceColor(s,index)])), sourceTotals=new Map(sources.map(s=>[s,0])), days=[...new Set(data.buckets.map(b=>b.day))], byDay=new Map(days.map(d=>[d,[]]));",
            "      data.buckets.forEach(b=>{byDay.get(b.day).push(b);sourceTotals.set(b.source,sourceTotals.get(b.source)+b.tasks);});",
            "      const displaySources=[...sources].sort((a,b)=>sourceTotals.get(b)-sourceTotals.get(a)||a.localeCompare(b)), max=Math.max(...days.map(d=>byDay.get(d).reduce((n,b)=>n+b.tasks,0)),1), tooltipDetails=new Map;",
            "      sourceChart.innerHTML=days.map(d=>{",
            "        const rowBySource=new Map(byDay.get(d).map(b=>[b.source,b])), rows=displaySources.map(s=>rowBySource.get(s)).filter(Boolean), total=rows.reduce((n,b)=>n+b.tasks,0);",
            "        return `<div class='source-day'>${rows.map(b=>{const key=encodeURIComponent(`${d}:${b.source}`);tooltipDetails.set(key,{day:d,source:b.source,tasks:b.tasks,total,rows});return `<div class='source-segment' role='img' tabindex='0' data-source-key='${esc(key)}' style='height:${100*b.tasks/max}%;background:${sourceColors.get(b.source)}' aria-label='${esc(`${d}, ${b.source}: ${b.tasks} tasks (${fmtSourcePct(b.tasks,total)})`)}' title='${esc(`${d}, ${b.source}: ${b.tasks} tasks (${fmtSourcePct(b.tasks,total)})`)}'></div>`;}).join('')}</div>`}).join('');",
            "      chartTooltipReady.then(tooltips=>{",
            "        if(!tooltips)return;",
            "        sourceChart.querySelectorAll('.source-segment').forEach(segment=>{",
            "          const details=tooltipDetails.get(segment.dataset.sourceKey);",
            "          if(!details||sourceMarks.has(segment))return;",
            "          sourceMarks.add(segment);",
            "          tooltips.bindChartMark(segment,()=>({heading:`${details.day} · ${details.total} tasks`,rows:details.rows.map(row=>({label:row.source,value:`${row.tasks} · ${fmtSourcePct(row.tasks,details.total)}`,current:row.source===details.source}))}));",
            "        });",
            "      });",
            "      sourceFreshness.textContent=`Last ${sourceDays} days · ${data.buckets.reduce((n,b)=>n+b.tasks,0)} terminal runs`;}).catch(e=>{sourceFreshness.textContent=`Job sources unavailable: ${e.message}`;});}",
            "  sourceButtons.forEach(b=>b.addEventListener('click',()=>{",
            "    sourceDays=Number(b.dataset.sourceDays);",
            "    try { localStorage.setItem(SOURCE_DAYS_KEY,String(sourceDays)); } catch (_) {}",
            "    sourceButtons.forEach(x=>x.classList.toggle('active',x===b));",
            "    chartTooltipReady.then(tooltips=>{if(tooltips)sourceChart.querySelectorAll('.source-segment').forEach(tooltips.hideChartTooltip);});",
            "    loadSources();",
            "  }));",
            "  loadSources();",
            "  const sourceTaskCount=segment=>Number(segment.getAttribute('aria-label').match(/: (\\d+) tasks/)[1]), fmtSourceAxis=value=>value>=1000?`${value/1000}k`:String(value), sourceAxis=max=>{const rough=max/3, power=10**Math.floor(Math.log10(rough)), step=[1,2,2.5,5,10].map(n=>n*power).find(n=>{const ticks=Math.ceil(max/n);return ticks>=2&&ticks<=4;})||max, ticks=Math.ceil(max/step);return {max:step*ticks,step,ticks};}; function addSourceAxis(){if(sourceChart.querySelector('.source-bars'))return;const days=[...sourceChart.children];if(!days.length)return;const totals=days.map(day=>[...day.children].reduce((total,segment)=>total+sourceTaskCount(segment),0)), max=Math.max(...totals,1), axis=sourceAxis(max), values=Array.from({length:axis.ticks+1},(_,index)=>index*axis.step), labels=values.map(value=>`<span class='source-axis-label' style='bottom:${100*value/axis.max}%'>${fmtSourceAxis(value)}</span>`).join(''), gridlines=values.slice(1).map(value=>`<span class='source-gridline' style='bottom:${100*value/axis.max}%'></span>`).join('');sourceChart.innerHTML=`<div class='source-axis' aria-label='Task count axis'>${labels}</div><div class='source-plot'><div class='source-grid' aria-hidden='true'>${gridlines}</div><div class='source-bars'></div></div>`;const bars=sourceChart.querySelector('.source-bars');days.forEach(day=>{[...day.children].forEach(segment=>{segment.style.height=`${100*sourceTaskCount(segment)/axis.max}%`;});bars.append(day);});} new MutationObserver(addSourceAxis).observe(sourceChart,{childList:true});",
            "  const fmtLag = value => value == null ? '—' : value >= 60 ? `${(value / 60).toFixed(value % 60 ? 1 : 0)}m` : `${value.toFixed(0)}s`;",
            "  const lagKey = startAt => { const date = new Date(startAt); return `${(date.getUTCDay()+6)%7}-${date.getUTCHours()}`; }; const setLagHover = key => document.querySelectorAll(`[data-lag-key=\"${key}\"]`).forEach(element => element.classList.add('lag-linked-hover')); const clearLagHover = () => document.querySelectorAll('.lag-linked-hover').forEach(element => element.classList.remove('lag-linked-hover')); const bindNativeLagHover = () => document.querySelectorAll('[data-lag-key]').forEach(element => { element.onmouseenter = startLagInspection ? null : () => setLagHover(element.dataset.lagKey); element.onmouseleave = startLagInspection ? null : clearLagHover; });",
            "  let startLagInspection;",
            "  function bindLagHover() { bindNativeLagHover(); if (startLagInspection) { startLagInspection.updateChart(startLagData); startLagInspection.updateHeatmap(startLagData); } }",
            "  import('/static/start-lag-inspection.js').then(({createStartLagInspection}) => { startLagInspection = createStartLagInspection({chart:lagChart, heatmap:lagHeatmap, formatTime:formatLagTime, formatLag:fmtLag, setHighlight:setLagHover, clearHighlight:clearLagHover}); if (startLagData) bindLagHover(); }).catch(() => {});",
            "  const formatLagTime = iso => formatTime(iso, timezoneMode), formatLagAxisTime = iso => timezoneMode === 'utc' ? `${iso.slice(5,16).replace('T',' ')} UTC` : new Date(iso).toLocaleString(undefined, {month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit'});",
            "  function formatLagRenderedTimes(data) { const usable=data.buckets.filter(b=>b.sufficient_samples); if(!usable.length)return;const first=data.buckets.indexOf(usable[0]),last=data.buckets.indexOf(usable.at(-1)),span=data.buckets.slice(first,last+1), labels=[...lagChart.querySelectorAll('text')].filter(label=>label.textContent.endsWith(' UTC')); if(labels.length>=2){labels[0].textContent=formatLagAxisTime(span[0].start_at);labels.at(-1).textContent=formatLagAxisTime(span.at(-1).start_at);} lagChart.querySelectorAll('rect.lag-point title').forEach((title,index)=>{const b=span[index];title.textContent=`${formatLagTime(b.start_at)}\\n${b.sample_count} samples\\np50 ${fmtLag(b.p50_seconds)}, p95 ${fmtLag(b.p95_seconds)}`;});lagChart.querySelectorAll('circle.lag-point title').forEach((title,index)=>{const b=usable[Math.floor(index/2)], percentile=index%2?'p95':'p50';title.textContent=`${formatLagTime(b.start_at)}\\n${percentile} ${fmtLag(index%2?b.p95_seconds:b.p50_seconds)}\\n${b.sample_count} samples`;}); }",
            "  const renderLagWithoutTimezone = renderLag; renderLag = data => { renderLagWithoutTimezone(data); formatLagRenderedTimes(data); };",
            "  function renderLag(data) { const usable = data.buckets.filter(b => b.sufficient_samples); if (!usable.length) { lagChart.innerHTML = `<text x='24' y='35' fill='#888'>Not enough observed terminal runs yet (need ${data.min_samples} per hour).</text>`; return; } const width=lagChart.clientWidth||960, height=lagChart.clientHeight||240, left=82, right=width-32, top=18, bottom=height-42; lagChart.setAttribute('viewBox',`0 0 ${width} ${height}`); const first=data.buckets.indexOf(usable[0]), last=data.buckets.indexOf(usable.at(-1)), span=data.buckets.slice(first,last+1), rawMax=Math.max(data.slo_seconds,...usable.map(b=>b.p95_seconds)), niceSteps=[60,120,300,600,900,1800,3600,7200,14400,21600,43200,86400], axisStep=niceSteps.find(step=>Math.ceil(rawMax/step)<=10)||niceSteps.at(-1), axisMax=Math.ceil(rawMax/axisStep)*axisStep, tickCount=axisMax/axisStep, labelEvery=Math.ceil(tickCount/5), maxCount=Math.max(...span.map(b=>b.sample_count),1), x=i=>span.length===1?(left+right)/2:left+i*(right-left)/(span.length-1), y=v=>bottom-v/axisMax*(bottom-top), axisLabel=v=>v>=3600?`${v/3600}h`:fmtLag(v), points=key=>usable.map(b=>`${x(span.indexOf(b)).toFixed(1)},${y(b[key])}`).join(' '); const bars=span.map((b,i)=>`<rect class='lag-point' data-lag-key='${lagKey(b.start_at)}' x='${x(i)-2}' y='${height-20-b.sample_count/maxCount*22}' width='4' height='${b.sample_count/maxCount*22}' fill='#555'><title>${b.start_at}\\n${b.sample_count} samples\\np50 ${fmtLag(b.p50_seconds)}, p95 ${fmtLag(b.p95_seconds)}</title></rect>`).join(''); const dots=usable.flatMap(b=>[['p50_seconds','#5dd'],['p95_seconds','#f90']].map(([key,color])=>`<circle class='lag-point' data-lag-bucket='${span.indexOf(b)}' data-lag-key='${lagKey(b.start_at)}' cx='${x(span.indexOf(b))}' cy='${y(b[key])}' r='4.5' fill='${color}'><title>${b.start_at}\\n${key === 'p50_seconds' ? 'p50' : 'p95'} ${fmtLag(b[key])}\\n${b.sample_count} samples</title></circle>`)).join(''); const lines=usable.length>=4?`<polyline points='${points('p50_seconds')}' fill='none' stroke='#5dd' stroke-width='2.5'/><polyline points='${points('p95_seconds')}' fill='none' stroke='#f90' stroke-width='2.5'/>`:''; const ticks=Array.from({length:tickCount+1},(_,i)=>i*axisStep).map((v,i)=>`<line x1='${left}' y1='${y(v)}' x2='${right}' y2='${y(v)}' stroke='#2d2d2d'/><line x1='${left-4}' y1='${y(v)}' x2='${left}' y2='${y(v)}' stroke='#666'/>${(i%labelEvery===0||v===axisMax)?`<text x='${left-8}' y='${y(v)+5}' text-anchor='end' fill='#aaa' font-size='14'>${axisLabel(v)}</text>`:''}`).join(''); lagChart.innerHTML=`${ticks}<line x1='${left}' y1='${y(data.slo_seconds)}' x2='${right}' y2='${y(data.slo_seconds)}' stroke='#f44' stroke-dasharray='5 4'/><text x='${left+4}' y='${y(data.slo_seconds)-5}' fill='#f77' font-size='14'>SLO ${fmtLag(data.slo_seconds)}</text><text x='${left}' y='${height-4}' fill='#999' font-size='14'>${span[0].start_at.slice(5,16)} UTC</text><text x='${right}' y='${height-4}' text-anchor='end' fill='#999' font-size='14'>${span.at(-1).start_at.slice(5,16)} UTC</text>${bars}${lines}${dots}`; }",
            "  function renderLagHeatmap(data) { const names=['Mon','Tue','Wed','Thu','Fri','Sat','Sun'], cells=new Map(data.heatmap.map(c=>[`${c.weekday}-${c.hour}`,c])), max=Math.max(data.slo_seconds,...data.heatmap.filter(c=>c.sufficient_samples).map(c=>c.p95_seconds||0)); let html=`<span></span>${[...Array(24).keys()].map(h=>`<span class='lag-hm-label'>${h}</span>`).join('')}`; for(let d=0;d<7;d++){html+=`<span class='lag-hm-label lag-hm-day'>${names[d]}</span>`;for(let h=0;h<24;h++){const c=cells.get(`${d}-${h}`), sparse=!c.sufficient_samples, intensity=c.p95_seconds==null?0:Math.min(100,100*c.p95_seconds/max), overSlo=!sparse&&c.p95_seconds>data.slo_seconds, title=`${names[d]} ${h}:00 UTC\\n${c.sample_count} samples\\np95: ${fmtLag(c.p95_seconds)}\\n${sparse?`Insufficient samples (need ${data.min_samples})`:`${c.started_within_slo_pct}% within SLO`}`;html+=`<div class='lag-hm-cell ${sparse?'insufficient':overSlo?'over-slo':''}' data-lag-key='${d}-${h}' style='background:color-mix(in srgb, var(--dashboard-util-low), var(--dashboard-util-high) ${intensity}%)' title='${esc(title)}'></div>`;}}lagHeatmap.innerHTML=html; }",
            "  function loadStartLag() { fetch(START_LAG_VISUALIZATION_URL).then(r=>r.ok?r.json():Promise.reject(new Error(`HTTP ${r.status}`))).then(data=>{startLagData=data;const hourly=data.buckets.filter(b=>b.sufficient_samples).length, heatmap=data.heatmap.filter(c=>c.sample_count).length; lagFreshness.textContent=`Last 7 days · SLO ${fmtLag(data.slo_seconds)} · ${hourly} hourly bucket${hourly===1?'':'s'} at ${data.min_samples}+ samples · ${heatmap} populated UTC heatmap cell${heatmap===1?'':'s'}`; renderLag(data); renderLagHeatmap(data); bindLagHover();}).catch(error=>{lagFreshness.textContent='Observed start lag could not be loaded.';lagChart.innerHTML=`<text x='24' y='35' fill='#f44'>${esc(error.message)}</text>`;}); }",
            "  loadStartLag();",
            "  const utilCard = (label, data) => {",
            "    if (data.status === 'error') return `<article class='util-card incomplete'><h3>${label}</h3><p class='bad'>Request error</p><p class='util-detail'>${esc(data.error || 'Unknown error')}</p></article>`;",
            "    const u = data.utilization;",
            "    if (!u || u.status === 'incomplete') return `<article class='util-card incomplete'><h3>${label}</h3><p>Collecting data</p><p class='util-detail'>Coverage: ${(u?.coverage_pct ?? 0).toFixed(1)}%</p></article>`;",
            "    if (u.status === 'partial') { const quality = u.utilization_pct > 100 ? `<p class='warn'>Over 100% — possible data-quality issue</p>` : ''; const capacity = u.available_worker_hours > 0 ? `Available: ${u.available_worker_hours.toFixed(2)} worker-hours` : 'No available capacity observed'; const utilization = u.utilization_pct === null ? '—' : `<strong>${u.utilization_pct.toFixed(1)}%</strong> utilization`; const coverage = Number(u.coverage_pct.toFixed(1)); return `<article class='util-card partial'><h3>${label}</h3><p>${utilization}</p><p class='util-detail'>Busy: ${u.busy_worker_hours.toFixed(2)} worker-hours<br>${capacity}<br>Coverage: ${coverage}% (metrics use observed periods only)</p>${quality}</article>`; }",
            "    if (u.status === 'unavailable') return `<article class='util-card complete'><h3>${label}</h3><p>No available capacity</p><p class='util-detail'>Busy: ${u.busy_worker_hours.toFixed(2)} worker-hours</p></article>`;",
            "    const quality = u.utilization_pct > 100 ? `<p class='warn'>Over 100% — possible data-quality issue</p>` : '';",
            "    return `<article class='util-card complete'><h3>${label}</h3><p><strong>${u.utilization_pct.toFixed(1)}%</strong> utilization</p><p class='util-detail'>Busy: ${u.busy_worker_hours.toFixed(2)} worker-hours<br>Available: ${u.available_worker_hours.toFixed(2)} worker-hours<br>Coverage: 100%</p>${quality}</article>`;",
            "  };",
            "  const coverageReason = reason => ({get_worker_error:'Worker lookup failed', recent_tasks_no_overlap:'Recent task windows did not overlap', dormant_reactivation:'Dormant devicepool worker reactivated', incomplete_poll:'Task poll was incomplete'})[reason] || reason;",
            "  function coverageEventsForBucket(events, bucket) { const bucketStart = new Date(bucket.start_at), bucketEnd = new Date(bucket.end_at); return events.filter(event => { const observed = new Date(event.observed_at), previous = event.previous_observed_at ? new Date(event.previous_observed_at) : observed; return previous < bucketEnd && observed > bucketStart; }); }",
            "  function collectionInterruption(events) { const groups = new Map(); events.filter(event => event.reason === 'recent_tasks_no_overlap').forEach(event => { const group = groups.get(event.observed_at) || []; group.push(event); groups.set(event.observed_at, group); }); return [...groups.values()].find(group => group.length >= 5) || null; }",
            "  function coverageBreakDetail(events, diagnosticsAvailable) { if (!diagnosticsAvailable) return 'Coverage-break diagnostics could not be loaded.'; if (!events.length) return 'No retained coverage-break event explains this gap.'; const groups = new Map(); events.forEach(event => { const key = `${event.observed_at}\\u0000${event.reason}`; groups.set(key, [...(groups.get(key) || []), event]); }); return [...groups.values()].flatMap(group => { if (group.length >= 5) { const event = group[0], previous = event.previous_window_count ?? '—', current = event.current_window_count ?? '—', overlap = event.overlap_count ?? '—'; return `Possible general task collection interruption: ${group.length} workers; windows: ${previous} → ${current}; overlap: ${overlap}`; } return group.map(event => { const workers = event.worker_id || 'unknown worker'; const previous = event.previous_window_count ?? '—', current = event.current_window_count ?? '—', overlap = event.overlap_count ?? '—'; return `${coverageReason(event.reason)}; worker: ${workers}; windows: ${previous} → ${current}; overlap: ${overlap}`; }); }).join('\\n'); }",
            "  let utilizationRequest = 0;",
            "  const utilizationFallbackTitles = new Map();",
            "  function clearUtilizationTooltips() {",
            "    const cells = [...utilTimeline.querySelectorAll('.util-hour')];",
            "    chartTooltipReady.then(tooltips => { if (tooltips) cells.forEach(tooltips.hideChartTooltip); });",
            "  }",
            "  function appendUtilizationHour(bucket, coverageBreaks) {",
            "    const bucketEvents = coverageEventsForBucket(coverageBreaks?.events || [], bucket);",
            "    const interruption = collectionInterruption(bucketEvents);",
            "    let cellClass = 'util-hour-error';",
            "    let status = 'Utilization unavailable';",
            "    let usage = null;",
            "    if (bucket.status === 'incomplete') {",
            "      cellClass = 'util-hour-incomplete';",
            "      status = 'No shared coverage';",
            "    } else if (bucket.status === 'unavailable') {",
            "      cellClass = 'util-hour-unavailable';",
            "      status = 'No available capacity';",
            "    } else if (['available', 'partial'].includes(bucket.status) && bucket.utilization_pct != null) {",
            "      cellClass = bucket.status === 'partial' ? 'util-hour-usage util-hour-partial' : 'util-hour-usage';",
            "      usage = Math.max(0, Math.min(100, bucket.utilization_pct));",
            "      status = bucket.utilization_pct.toFixed(1) + '% utilization';",
            "    }",
            "    const cell = document.createElement('div');",
            "    cell.className = 'util-hour ' + cellClass + (interruption ? ' util-hour-collection-interruption' : '');",
            "    if (usage !== null) {",
            "      cell.style.backgroundColor = 'color-mix(in srgb, var(--dashboard-util-low), var(--dashboard-util-high) ' + usage + '%)';",
            "    }",
            "    const rows = [",
            "      {label: 'Status', value: status},",
            "      {label: 'Busy worker-hours', value: bucket.busy_worker_hours ?? '—'},",
            "      {label: 'Available worker-hours', value: bucket.available_worker_hours ?? '—'},",
            "      {label: 'Coverage', value: bucket.coverage_pct.toFixed(1) + '%'},",
            "    ];",
            "    const note = bucket.complete ? '' : coverageBreakDetail(bucketEvents, coverageBreaks !== null);",
            "    const heading = () => formatTime(bucket.start_at, timezoneMode) + ' – ' + formatTime(bucket.end_at, timezoneMode);",
            "    const fallback = () => [heading(), ...rows.map(row => row.label + ': ' + row.value), note].filter(Boolean).join('\\n');",
            "    cell.title = fallback();",
            "    utilizationFallbackTitles.set(cell, fallback);",
            "    utilTimeline.appendChild(cell);",
            "    chartTooltipReady.then(tooltips => {",
            "      if (!tooltips || !utilTimeline.contains(cell)) return;",
            "      utilizationFallbackTitles.delete(cell);",
            "      cell.tabIndex = cell === utilTimeline.firstElementChild ? 0 : -1;",
            "      cell.setAttribute('role', 'img');",
            "      cell.setAttribute('aria-label', 'Hourly utilization');",
            "      cell.addEventListener('focus', () => {",
            "        for (const mark of utilTimeline.children) mark.tabIndex = mark === cell ? 0 : -1;",
            "      });",
            "      tooltips.bindChartMark(cell, () => ({heading: heading(), rows, note}));",
            "    });",
            "  }",
            "  utilTimeline.addEventListener('keydown', event => {",
            "    const cells = [...utilTimeline.querySelectorAll('.util-hour')];",
            "    const index = cells.indexOf(event.target);",
            "    const offsets = {ArrowLeft: -1, ArrowRight: 1};",
            "    if (index < 0 || !Object.hasOwn(offsets, event.key)) return;",
            "    event.preventDefault();",
            "    cells[Math.max(0, Math.min(cells.length - 1, index + offsets[event.key]))].focus();",
            "  });",
            "  function loadUtilizationTimeline() {",
            "    if (!utilDataThrough) return;",
            "    const requestId = ++utilizationRequest;",
            "    const end = new Date(utilDataThrough);",
            "    const start = new Date(end.getTime() - utilTimelineHours * 3600000);",
            "    const coverageQuery = new URLSearchParams({start: start.toISOString(), end: end.toISOString()});",
            "    const query = new URLSearchParams(coverageQuery);",
            "    query.set('bucket_seconds', '3600');",
            "    clearUtilizationTooltips();",
            "    utilizationFallbackTitles.clear();",
            "    utilTimeline.textContent = 'Loading hourly timeline…';",
            "    Promise.all([",
            "      fetch(UTIL_TIMELINE_URL + '?' + query).then(r => r.ok ? r.json() : Promise.reject(new Error('HTTP ' + r.status))),",
            "      fetch(COVERAGE_BREAKS_URL + '?' + coverageQuery).then(r => r.ok ? r.json() : Promise.reject(new Error('HTTP ' + r.status))).catch(() => null),",
            "    ]).then(([data, coverageBreaks]) => {",
            "      if (requestId !== utilizationRequest) return;",
            "      utilTimeline.style.gridTemplateColumns = 'repeat(' + data.buckets.length + ', minmax(1rem, 1fr))';",
            "      utilTimeline.textContent = '';",
            "      [...data.buckets].reverse().forEach(bucket => appendUtilizationHour(bucket, coverageBreaks));",
            "    }).catch(error => {",
            "      if (requestId !== utilizationRequest) return;",
            "      utilTimeline.style.gridTemplateColumns = '1fr';",
            "      utilTimeline.innerHTML = '<span class=\"bad\">Hourly timeline unavailable: ' + esc(error.message) + '</span>';",
            "    });",
            "  }",
            "  function setUtilizationTimeline(hours) { utilTimelineHours = hours; utilTimelineButtons.forEach(button => button.classList.toggle('active', Number(button.dataset.hours) === hours)); try { localStorage.setItem(UTIL_TIMELINE_KEY, String(hours)); } catch (_) {} loadUtilizationTimeline(); }",
            "  utilTimelineButtons.forEach(button => button.addEventListener('click', () => setUtilizationTimeline(Number(button.dataset.hours))));",
            "  fetch(UTIL_SUMMARY_URL).then(r => r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))).then(data => {",
            "    const through = data.data_through; const age = through ? Math.max(0, Math.round((Date.now() - new Date(through)) / 60000)) : null;",
            "    utilFreshness.textContent = through ? `Data through ${formatTime(through, timezoneMode)} (${age < 60 ? age + 'm' : Math.floor(age / 60) + 'h'} old)` : 'Collecting data: no common coverage boundary yet.';",
            "    utilCards.innerHTML = ['1h','24h','7d','30d'].map(label => utilCard(label, data.windows[label] || {status:'ok', utilization:null})).join('');",
            "    utilDataThrough = through; if (through) setUtilizationTimeline(utilTimelineHours); else utilTimeline.textContent = 'Collecting data: no complete hourly timeline yet.';",
            "  }).catch(error => { utilFreshness.textContent = 'Utilization could not be loaded.'; utilCards.innerHTML = ['1h','24h','7d','30d'].map(label => utilCard(label, {status:'error', error:error.message})).join(''); utilTimeline.innerHTML = `<span class='bad'>Hourly timeline unavailable: ${esc(error.message)}</span>`; });",
            "  const tip = document.getElementById('hm-tip');",
            "  document.querySelectorAll('.hm-cell').forEach(cell => {",
            "    cell.addEventListener('mouseenter', e => {",
            "      const d = JSON.parse(cell.dataset.info);",
            "      const wid = cell.closest('tr').dataset.wid;",
            "      const lines = [`<div class='tip-worker'>${wid}</div>`, `<div class='tip-period'>${d.period}</div>`];",
            "      if (d.ok) lines.push(`<div class='tip-ok'>✓ ok: ${d.ok}</div>`);",
            "      const cats = Object.entries(d.cats || {});",
            "      cats.sort((a, b) => {",
            "        const sa = SEV_ORDER[HM_SEV[a[0]]] ?? 3, sb = SEV_ORDER[HM_SEV[b[0]]] ?? 3;",
            "        return sa !== sb ? sa - sb : b[1] - a[1];",
            "      });",
            "      for (const [cat, cnt] of cats) {",
            "        const sev = HM_SEV[cat] || 'low';",
            "        lines.push(`<div class='${SEV_CLASS[sev]}'>${SEV_ICON[sev]} ${cat}: ${cnt}</div>`);",
            "      }",
            "      if (!d.ok && cats.length === 0) lines.push(`<div class='tip-dim'>no activity</div>`);",
            "      tip.innerHTML = lines.join('');",
            "      tip.style.display = 'block';",
            "    });",
            "    cell.addEventListener('mousemove', e => {",
            "      const x = e.clientX + 14, y = e.clientY + 14;",
            "      tip.style.left = (x + tip.offsetWidth > window.innerWidth ? e.clientX - tip.offsetWidth - 8 : x) + 'px';",
            "      tip.style.top  = (y + tip.offsetHeight > window.innerHeight ? e.clientY - tip.offsetHeight - 8 : y) + 'px';",
            "    });",
            "    cell.addEventListener('mouseleave', () => { tip.style.display = 'none'; });",
            "  });",
            "  // Heatmap clipboard copy",
            "  document.querySelectorAll('.hm-copy').forEach(btn => {",
            "    btn.addEventListener('click', e => {",
            "      e.preventDefault(); e.stopPropagation();",
            "      navigator.clipboard.writeText(btn.dataset.wid).then(() => {",
            "        btn.classList.add('copied');",
            "        setTimeout(() => btn.classList.remove('copied'), 1000);",
            "      });",
            "    });",
            "  });",
            "  // Recent failure reporting window persists across pool detail pages.",
            "  const RECENT_FAILURES_STORAGE_KEY = 'pool-classifier:detail:recent-failures-window';",
            "  const recentFailureButtons = [...document.querySelectorAll('[data-recent-failures-window]')];",
            "  const recentFailureList = document.getElementById('recent-failures-list');",
            "  const recentFailureEmpty = document.getElementById('recent-failures-empty');",
            "  function setRecentFailuresWindow(window) {",
            "    recentFailureButtons.forEach(button => { const active = button.dataset.recentFailuresWindow === window; button.classList.toggle('active', active); button.setAttribute('aria-pressed', String(active)); });",
            "    document.querySelectorAll('[data-failure-count-window]').forEach(count => count.classList.toggle('active', count.dataset.failureCountWindow === window));",
            "    if (!recentFailureList) return;",
            "    const cards = [...recentFailureList.querySelectorAll('.recent-failure')];",
            "    cards.sort((a, b) => Number(a.dataset.severityRank) - Number(b.dataset.severityRank) || Number(b.dataset[`failureCount${window}`]) - Number(a.dataset[`failureCount${window}`]) || a.dataset.category.localeCompare(b.dataset.category));",
            "    let visible = 0;",
            "    cards.forEach(card => { const active = Number(card.dataset[`failureCount${window}`]) > 0; card.hidden = !active; card.querySelectorAll('[data-recent-failure-workers]').forEach(list => { list.hidden = list.dataset.recentFailureWorkers !== window; }); if (active) { recentFailureList.appendChild(card); visible += 1; } });",
            "    recentFailureEmpty.hidden = visible !== 0;",
            "    layoutRecentFailureWorkers();",
            "  }",
            "  function layoutRecentFailureWorkers() { document.querySelectorAll('[data-recent-failure-workers]:not([hidden])').forEach(list => { const workers = [...list.querySelectorAll('.recent-failure-worker')], more = list.querySelector('.recent-failure-more'), hidden = []; workers.forEach(worker => { worker.hidden = false; }); more.hidden = true; more.textContent = ''; while (workers.length - hidden.length > 1 && list.scrollWidth > list.clientWidth) { const worker = workers[workers.length - hidden.length - 1]; worker.hidden = true; hidden.unshift(worker); } if (hidden.length) { more.hidden = false; const updateMore = () => { more.textContent = ` · +${hidden.length} more`; more.title = hidden.map(worker => worker.dataset.workerSummary).join(' · '); }; updateMore(); while (workers.length - hidden.length > 1 && list.scrollWidth > list.clientWidth) { const worker = workers[workers.length - hidden.length - 1]; worker.hidden = true; hidden.unshift(worker); updateMore(); } } }); }",
            "  window.addEventListener('resize', layoutRecentFailureWorkers);",
            "  recentFailureButtons.forEach(button => button.addEventListener('click', () => { const window = button.dataset.recentFailuresWindow; try { localStorage.setItem(RECENT_FAILURES_STORAGE_KEY, window); } catch (_) {} setRecentFailuresWindow(window); }));",
            "  let initialRecentFailuresWindow = '24h'; try { const saved = localStorage.getItem(RECENT_FAILURES_STORAGE_KEY); if (saved === '24h' || saved === '7d') initialRecentFailuresWindow = saved; } catch (_) {}",
            "  const linkedFailuresWindow = new URLSearchParams(window.location.search).get('failures_window'); if (linkedFailuresWindow === '24h' || linkedFailuresWindow === '7d') initialRecentFailuresWindow = linkedFailuresWindow;",
            "  setRecentFailuresWindow(initialRecentFailuresWindow);",
            "  // Auto-refresh via localStorage so preference survives reloads.",
            "  const arButtons = [...document.querySelectorAll('[data-autorefresh]')];",
            "  let arTimer = null;",
            "  function setAutoRefresh(enabled) {",
            "    localStorage.setItem('autorefresh', enabled ? 'on' : 'off');",
            "    arButtons.forEach(button => { const active = (button.dataset.autorefresh === 'on') === enabled; button.classList.toggle('active', active); button.setAttribute('aria-pressed', String(active)); });",
            "    clearTimeout(arTimer);",
            "    arTimer = enabled ? setTimeout(() => location.reload(), 300000) : null;",
            "  }",
            "  arButtons.forEach(button => button.addEventListener('click', () => setAutoRefresh(button.dataset.autorefresh === 'on')));",
            "  setAutoRefresh(localStorage.getItem('autorefresh') !== 'off');",
            "  function formatTime(iso, mode) {",
            "    const d = new Date(iso);",
            "    if (mode === 'utc') return iso.slice(0,19).replace('T',' ') + ' UTC';",
            "    return d.toLocaleString(undefined, {year:'numeric',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'});",
            "  }",
            "  function updateUtilFreshness() { if (!utilDataThrough) return; const age=Math.max(0,Math.round((Date.now()-new Date(utilDataThrough))/60000));utilFreshness.textContent=`Data through ${formatTime(utilDataThrough, timezoneMode)} (${age<60?age+'m':Math.floor(age/60)+'h'} old)`; }",
            "  function updateUtilizationTimelineTimes() {",
            "    clearUtilizationTooltips();",
            "    for (const [cell, title] of utilizationFallbackTitles) cell.title = title();",
            "  }",
            "  const timezoneButtons = [...document.querySelectorAll('[data-timezone]')];",
            "  function updateTimes(mode) {",
            "    document.querySelectorAll('.utc-time').forEach(el => el.textContent = formatTime(el.dataset.utc, mode));",
            "    document.querySelectorAll('.utc-tooltip').forEach(el => { el.title = formatTime(el.dataset.utc, mode); });",
            "  }",
            "  function setTimezone(mode) {",
            "    timezoneMode = mode;",
            "    timezoneButtons.forEach(button => { const active = button.dataset.timezone === mode; button.classList.toggle('active', active); button.setAttribute('aria-pressed', String(active)); });",
            "    updateTimes(mode);",
            "    updateUtilFreshness();",
            "    updateUtilizationTimelineTimes();",
            "    if (startLagData) { renderLag(startLagData); bindLagHover(); }",
            "  }",
            "  const TIMEZONE_STORAGE_KEY = 'pool-classifier:detail:timezone';",
            "  timezoneButtons.forEach(button => button.addEventListener('click', () => { const mode=button.dataset.timezone; setTimezone(mode); try { localStorage.setItem(TIMEZONE_STORAGE_KEY,mode); } catch (_) {} }));",
            "  let initialTimezone='local'; try { const savedTimezone=localStorage.getItem(TIMEZONE_STORAGE_KEY); if(savedTimezone==='local'||savedTimezone==='utc')initialTimezone=savedTimezone; } catch (_) {}",
            "  setTimezone(initialTimezone);",
            "  function cellVal(tr, idx) {",
            "    const el = tr.children[idx];",
            "    const u = el.querySelector('[data-utc]');",
            "    return u ? u.dataset.utc : el.textContent.trim();",
            "  }",
            "  function sortTable(th) {",
            "    const tbody = th.closest('table').querySelector('tbody');",
            "    const idx = [...th.parentElement.children].indexOf(th);",
            "    const asc = th.dataset.sort === 'desc';",
            "    th.closest('thead').querySelectorAll('th').forEach(h => delete h.dataset.sort);",
            "    th.dataset.sort = asc ? 'asc' : 'desc';",
            "    const rows = [...tbody.querySelectorAll('tr')];",
            "    rows.sort((a, b) => {",
            "      const av = cellVal(a,idx), bv = cellVal(b,idx);",
            "      const ad = Date.parse(av), bd = Date.parse(bv);",
            "      if (!isNaN(ad) && !isNaN(bd)) { const cmp = ad - bd; return asc ? cmp : -cmp; }",
            "      const an = parseFloat(av.replace('%','')), bn = parseFloat(bv.replace('%',''));",
            "      const cmp = (!isNaN(an) && !isNaN(bn)) ? an - bn : av.localeCompare(bv, undefined, {numeric:true, sensitivity:'base'});",
            "      return asc ? cmp : -cmp;",
            "    });",
            "    rows.forEach(r => tbody.appendChild(r));",
            "  }",
            "  document.querySelectorAll('table:not(.not-sortable) th').forEach(th => th.addEventListener('click', () => sortTable(th)));",
            "</script>",
            f'<p class="footer">generated on <span class="utc-time" data-utc="{now.isoformat()}">{now.strftime("%Y-%m-%d %H:%M:%S UTC")}</span></p>',
            "</body>",
            "</html>",
            "",
        ]

        return "\n".join(parts)
