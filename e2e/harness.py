"""Infrastructure for the SCENT e2e checks: Trino client, docker compose wrapper, reporting.

Nothing in here knows *what* is verified; verify.py owns the scenarios.
Standard library only, so it runs unchanged on Linux, macOS and Windows.
"""
from __future__ import annotations

import json
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, List, Optional

E2E_DIR = Path(__file__).resolve().parent
COORDINATOR_URL = "http://localhost:8080"
WORKER_CACHE_DIR = "/tmp/scent-cache"

# docker compose service names
COORDINATOR = "trino-coordinator"
WORKER = "trino-worker"
POSTGRES = "postgres"


class QueryError(RuntimeError):
    """Trino reported a failure for a statement."""


class Abort(Exception):
    """The environment is broken, so later scenarios cannot produce meaningful results."""


# ---------------------------------------------------------------- Trino client

@dataclass(frozen=True)
class Result:
    columns: list
    rows: list

    def scalar(self):
        return self.rows[0][0] if self.rows else None

def scalar(result: Result):
    return result.scalar()


def row_count(result: Result) -> int:
    return len(result.rows)


def column_values(result: Result, column_name: str, limit: Optional[int] = None) -> list:
    """Return values from a named result column, optionally limited to the first rows."""
    try:
        index = result.columns.index(column_name)
    except ValueError as error:
        raise ValueError(f"result has no column named {column_name!r}: {result.columns}") from error
    rows = result.rows if limit is None else result.rows[:limit]
    return [row[index] for row in rows]


class Trino:
    """Minimal /v1/statement client: POST the SQL, then follow nextUri until done."""

    def __init__(self, url: str = COORDINATOR_URL, user: str = "e2e", timeout: int = 120):
        self.url = url
        self.user = user
        self.timeout = timeout

    def query(self, sql: str) -> Result:
        url: Optional[str] = f"{self.url}/v1/statement"
        body: Optional[bytes] = sql.encode()
        columns: Optional[list] = None
        rows: list = []
        while url:
            request = urllib.request.Request(
                url,
                data=body,
                method="POST" if body is not None else "GET",
                headers={"X-Trino-User": self.user},
            )
            body = None
            payload = self._send(request)
            if columns is None and payload.get("columns"):
                columns = [column["name"] for column in payload["columns"]]
            rows.extend(payload.get("data", []))
            error = payload.get("error")
            if error:
                raise QueryError(error.get("message", "Trino query failed"))
            url = payload.get("nextUri")
        return Result(columns or [], rows)

    def coordinator_ready(self) -> bool:
        with urllib.request.urlopen(f"{self.url}/v1/info", timeout=5) as response:
            return json.load(response).get("starting") is False

    def _send(self, request: urllib.request.Request) -> dict:
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raw = error.read().decode(errors="replace")
            try:
                payload = json.loads(raw)
            except ValueError:
                payload = None
            if isinstance(payload, dict) and payload.get("error"):
                return payload
            raise QueryError(f"HTTP {error.code}: {raw[:500]}") from error


# ------------------------------------------------------------ docker compose

class Stack:
    """Thin wrapper over `docker compose`, always run from the e2e directory."""

    def __init__(self, directory: Path = E2E_DIR):
        self.directory = directory

    def compose(self, *args: str, stdin: Optional[str] = None) -> str:
        stdin_args = {"input": stdin} if stdin is not None else {"stdin": subprocess.DEVNULL}
        completed = subprocess.run(
            ["docker", "compose", *args],
            cwd=self.directory,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=True,
            **stdin_args,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed: {completed.stderr.strip()}")
        return completed.stdout

    def logs(self, service: str) -> str:
        return self.compose("logs", "--no-color", service)

    def log_count(self, service: str, needle: str) -> int:
        """Number of log lines containing `needle` (same unit as `grep -c`)."""
        return sum(needle in line for line in self.logs(service).splitlines())

    def log_count_by_container(self, service: str, needle: str) -> dict[str, int]:
        """Count matching log lines separately for every container of a Compose service."""
        counts = {}
        for container_id in self.container_ids(service):
            completed = subprocess.run(
                ["docker", "logs", container_id],
                text=True, encoding="utf-8", errors="replace", capture_output=True,
            )
            if completed.returncode != 0:
                raise RuntimeError(f"docker logs {container_id} failed: {completed.stderr.strip()}")
            # Container applications may log to either stream; Docker routes each stream back
            # through the corresponding CLI stream.
            output = completed.stdout + "\n" + completed.stderr
            counts[container_id] = sum(needle in line for line in output.splitlines())
        return counts

    def restart(self, service: str) -> None:
        self.compose("restart", service)

    def stop(self, service: str) -> None:
        self.compose("stop", service)

    def start(self, service: str) -> None:
        self.compose("start", service)

    def container_ids(self, service: str) -> List[str]:
        return self.compose("ps", "-q", service).split()

    def exec_container(self, container_id: str, *command: str) -> str:
        completed = subprocess.run(
            ["docker", "exec", container_id, *command],
            text=True, encoding="utf-8", errors="replace", capture_output=True,
        )
        if completed.returncode != 0:
            raise RuntimeError(f"docker exec {container_id} {' '.join(command)} failed: {completed.stderr.strip()}")
        return completed.stdout

    def worker_files_by_container(
        self,
        name: str = "*.parquet",
        path_contains: Optional[str] = None,
    ) -> dict[str, List[str]]:
        """List matching cache files separately for every worker container."""
        files_by_container = {}
        for container_id in self.container_ids(WORKER):
            output = self.exec_container(
                container_id, "find", WORKER_CACHE_DIR, "-type", "f", "-name", name,
            )
            files = [line.strip() for line in output.splitlines() if line.strip()]
            files_by_container[container_id] = [
                path for path in files if path_contains is None or path_contains in path
            ]
        return files_by_container

    def cache_mount(self, container_id: str) -> Optional[tuple[str, str]]:
        """(type, source) of the cache mount of a container, or None when it is not mounted."""
        inspected = subprocess.run(
            ["docker", "inspect", container_id],
            text=True, encoding="utf-8", errors="replace", capture_output=True, check=True,
        ).stdout
        for mount in json.loads(inspected)[0].get("Mounts", []):
            if mount.get("Destination") == WORKER_CACHE_DIR:
                return mount.get("Type", ""), mount.get("Source", "")
        return None

    def psql(self, sql: str) -> str:
        return self.compose(
            "exec", "-T", POSTGRES, "psql", "-U", "test", "-d", "test",
            "-v", "ON_ERROR_STOP=1", "-At", stdin=sql,
        )


def wait_until(probe, attempts, interval) -> bool:
    last_error = None
    for attempt in range(attempts):
        try:
            if probe():
                return True
        except (OSError, RuntimeError, ValueError) as error:
            last_error = error
        if attempt < attempts - 1:
            time.sleep(interval)
    if last_error:
        #Remember the last exception and print it on timeout
        print(f"   gave up waiting; last error: {last_error}")
    return False


class LogDelta:
    """Counts matching log lines emitted while the `with` block runs: `.delta` afterwards."""

    def __init__(self, stack: Stack, service: str, needle: str):
        self.stack, self.service, self.needle = stack, service, needle
        self.before = 0
        self.delta = 0

    def __enter__(self) -> "LogDelta":
        self.before = self.stack.log_count(self.service, self.needle)
        return self

    def __exit__(self, *exc_info) -> bool:
        self.delta = self.stack.log_count(self.service, self.needle) - self.before
        return False


# ------------------------------------------------------------------- reporting

class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0

    def section(self, title: str) -> None:
        print(f"== {title}", flush=True)

    def check(self, name: str, expected, actual) -> bool:
        if actual == expected:
            print(f"PASS: {name}", flush=True)
            self.passed += 1
            return True
        print(f"FAIL: {name} (want {expected!r}, got {actual!r})", flush=True)
        self.failed += 1
        return False

    def summary(self) -> int:
        print(f"\n== {self.passed} passed, {self.failed} failed")
        return 0 if self.failed == 0 else 1


class Context:
    """What scenarios receive: the stack, a Trino client and the report, plus small helpers."""

    def __init__(self, stack: Stack, trino: Trino, report: Report):
        self.stack = stack
        self.trino = trino
        self.report = report

    def query(self, sql: str) -> Result:
        return self.trino.query(sql)

    def check(self, name: str, expected, actual) -> bool:
        return self.report.check(name, expected, actual)

    def check_query(self, name: str, sql: str, expected, extract: Callable[[Result], object] = row_count) -> bool:
        try:
            actual = extract(self.trino.query(sql))
        except Exception as error:  # report it and let later checks run
            actual = f"query error: {error}"
        return self.report.check(name, expected, actual)

    def require(self, name: str, ok: bool) -> None:
        """A check the rest of the run depends on: failing it aborts the run."""
        self.report.check(name, True, bool(ok))
        if not ok:
            raise Abort(name)
