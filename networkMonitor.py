#!/usr/bin/env python3
"""Network monitoring daemon with web dashboard and HTML reports.

Design overview
===============

Goals
-----
- Continuously monitor network connectivity from an office machine.
- Record latency measurements (via ping) on a fixed interval (default: every 10 minutes).
- Record bandwidth measurements (via a speed test) on a fixed interval (default: every 30 minutes).
- Expose a simple HTTP dashboard on the local network to view live metrics and trends.
- Generate daily and weekly human-readable HTML reports, with charts saved under ``./logs/images``.
- Allow reviewing generated logs and reports directly from the dashboard.

High-level architecture
-----------------------
- **Storage**: A local SQLite database holds two log tables:

  - ``latency_log`` – individual ping test results.
  - ``bandwidth_log`` – individual bandwidth test results.

- **Scheduler**: The `schedule` library runs recurring jobs in a background thread:

  - Latency test every N minutes (default 10).
  - Bandwidth test every M minutes (default 30).
  - Daily report generation once per day (for the previous calendar day).
  - Weekly report generation once per week (for the previous 7 days).

- **Monitoring logic**: The ``NetworkMonitor`` class encapsulates:

  - Database initialization and access helpers.
  - Latency test (ICMP ping via the system ``ping`` command, with platform-aware flags).
  - Bandwidth test (via the ``speedtest-cli`` Python module).
  - Report generation for daily and weekly HTML summaries.
  - Chart generation via ``matplotlib`` (saved under ``./logs/images`` with timestamped names).

- **Web dashboard**: A small Flask application provides:

  - ``/`` – Single-page dashboard with embedded JavaScript and Chart.js charts.
  - ``/api/latency`` – JSON time series for latency, over a configurable lookback window.
  - ``/api/bandwidth`` – JSON time series for bandwidth, over a configurable lookback window.
  - ``/api/reports`` – JSON listing of available daily and weekly HTML reports.
  - ``/reports/<path:filename>`` – Serves generated HTML reports and chart images.

- **Deployment model**: The script runs as a long-lived process on an office machine.
  It listens on a configurable host/port (e.g. ``0.0.0.0:5000``) so other devices
  on the local network can access the dashboard via HTTP. For HTTPS, a reverse
  proxy (e.g. nginx, Caddy, or a corporate load balancer) is recommended.

Assumptions and target platforms
--------------------------------
- Target Python: 3.9+ (tested design against 3.9/3.10-style features).
- Target OS:

  - Linux or macOS as primary target (using the standard ``ping`` CLI).
  - Windows is also supported by switching to the appropriate ``ping`` flags.

- Time handling uses the local system time for simplicity (as returned by
  ``datetime.now()``). Reports and charts will therefore be in local time.

Environment and dependencies
----------------------------
The script relies on the following third-party libraries:

- ``flask`` – HTTP server and JSON API for the dashboard.
- ``schedule`` – Simple job scheduler for recurring tasks.
- ``matplotlib`` – Chart generation for daily/weekly reports.
- ``speedtest-cli`` – Bandwidth tests against public speedtest.net servers.

If you use Anaconda/Miniconda, you can install compatible packages with, for example::

    conda install -c conda-forge flask schedule matplotlib speedtest-cli

For a standard ``venv`` + pip setup, you can install dependencies with::

    pip install flask schedule matplotlib speedtest-cli

Command-line interface
----------------------
The script exposes configuration via command-line arguments using ``argparse``:

- ``--db-path`` – Path to the SQLite database file (default: ``network_monitor.db``).
- ``--logs-dir`` – Directory for daily/weekly HTML reports and images (default: ``logs``).
- ``--ping-target`` – Host to ping for latency tests (default: ``8.8.8.8``).
- ``--latency-interval-min`` – Minutes between latency tests (default: ``10``).
- ``--bandwidth-interval-min`` – Minutes between bandwidth tests (default: ``30``).
- ``--daily-report-time`` – Local time ``HH:MM`` to generate the daily report for the previous day (default: ``00:05``).
- ``--weekly-report-weekday`` – Weekday name to generate the weekly report (default: ``monday``).
- ``--weekly-report-time`` – Local time ``HH:MM`` to generate the weekly report for the preceding 7 days (default: ``00:10``).
- ``--host`` – Interface for the dashboard HTTP server (default: ``0.0.0.0``).
- ``--port`` – Port for the dashboard HTTP server (default: ``5000``).
- ``--log-level`` – Logging level (default: ``INFO``).

Data model
----------

SQLite tables (created automatically on first run):

- ``latency_log``::

    id          INTEGER PRIMARY KEY AUTOINCREMENT
    timestamp   TEXT NOT NULL (ISO 8601 local time)
    target      TEXT NOT NULL
    latency_ms  REAL NULL
    success     INTEGER NOT NULL (1 = success, 0 = failure)

- ``bandwidth_log``::

    id              INTEGER PRIMARY KEY AUTOINCREMENT
    timestamp       TEXT NOT NULL (ISO 8601 local time)
    download_mbps   REAL NULL
    upload_mbps     REAL NULL
    ping_ms         REAL NULL
    server_name     TEXT NULL
    server_sponsor  TEXT NULL

Report generation
-----------------

- **Daily reports** (``daily_YYYYMMDD.html``):

  - Cover a single calendar day in local time.
  - Include statistics for latency and bandwidth tests.
  - Include charts for latency, download speed, and upload speed.
  - Images are stored under ``./logs/images`` with date-stamped filenames
    (e.g. ``latency_20260130.png``) to avoid overwriting and to be easy to find.

- **Weekly reports** (``weekly_YYYYMMDD_YYYYMMDD.html``):

  - Cover the preceding 7-day period (inclusive), ending with the day before the
    report is generated.
  - Include aggregated statistics and charts over the week.

Both report types are accessible via the dashboard's report list and served by
Flask under ``/reports/...``.

Threading and concurrency
-------------------------

- The scheduler loop runs in a dedicated daemon thread, executing scheduled jobs.
- The Flask development server runs in the main thread by default.
- Each database operation opens a short-lived SQLite connection (per call), which
  is safe across threads. A simple lock protects concurrent writes from tests and
  report generation, though SQLite itself serializes writes.

Usage
-----

1. Install Python 3.9+ and the dependencies.
2. Run the script, for example::

       python network_monitor.py --host 0.0.0.0 --port 5000

3. Visit ``http://<office-machine-ip>:5000/`` from another device on the local
   network to see the live dashboard.
4. Daily and weekly HTML reports will appear under ``./logs`` as the monitor runs.

"""

from __future__ import annotations

import argparse
import logging
import platform
import sqlite3
import subprocess
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import matplotlib.pyplot as plt
from flask import (Flask, Response, abort, jsonify, request,
                   send_from_directory)
import schedule
import speedtest


@dataclass
class LatencySample:
    """Represents a single latency measurement.

    Attributes:
        timestamp: ISO 8601 local timestamp for the measurement.
        target: Host that was pinged.
        latency_ms: Measured round-trip latency in milliseconds, or None
            if the measurement failed.
        success: True if the ping succeeded, False otherwise.
    """

    timestamp: str
    target: str
    latency_ms: Optional[float]
    success: bool


@dataclass
class BandwidthSample:
    """Represents a single bandwidth measurement.

    Attributes:
        timestamp: ISO 8601 local timestamp for the measurement.
        download_mbps: Measured download throughput in megabits per second,
            or None if the test failed.
        upload_mbps: Measured upload throughput in megabits per second,
            or None if the test failed.
        ping_ms: Reported latency to the selected server, in milliseconds,
            or None if unavailable.
        server_name: Name of the speed test server, if provided.
        server_sponsor: Sponsor of the speed test server, if provided.
    """

    timestamp: str
    download_mbps: Optional[float]
    upload_mbps: Optional[float]
    ping_ms: Optional[float]
    server_name: Optional[str]
    server_sponsor: Optional[str]


class NetworkMonitor:
    """Handles network tests, data persistence, and report generation.

    This class is responsible for interacting with SQLite, performing latency
    and bandwidth tests, and generating daily/weekly HTML reports and charts.

    Thread safety:
        Each operation opens and closes its own SQLite connection. A simple
        threading lock is used to serialize database writes from multiple
        scheduled jobs.

    Attributes:
        db_path: Filesystem path to the SQLite database file.
        logs_dir: Directory for daily/weekly HTML reports.
        images_dir: Subdirectory of ``logs_dir`` used for chart images.
        ping_target: Host to ping when performing latency tests.
    """

    def __init__(self, db_path: str | Path, logs_dir: str | Path, ping_target: str) -> None:
        """Initializes a NetworkMonitor.

        Args:
            db_path: Path to the SQLite database file.
            logs_dir: Directory to contain daily/weekly reports and images.
            ping_target: Hostname or IP address to ping for latency tests.
        """
        self.db_path = Path(db_path)
        self.logs_dir = Path(logs_dir)
        self.images_dir = self.logs_dir / "images"
        self.ping_target = ping_target
        self._lock = threading.Lock()

        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.images_dir.mkdir(parents=True, exist_ok=True)

    def initialize_database(self) -> None:
        """Creates tables in the SQLite database if they do not already exist."""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS latency_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    target TEXT NOT NULL,
                    latency_ms REAL,
                    success INTEGER NOT NULL
                )
                """
            )
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS bandwidth_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    download_mbps REAL,
                    upload_mbps REAL,
                    ping_ms REAL,
                    server_name TEXT,
                    server_sponsor TEXT
                )
                """
            )
            conn.commit()
        logging.debug("Database initialized at %s", self.db_path)

    def _get_connection(self) -> sqlite3.Connection:
        """Creates a new SQLite connection.

        Returns:
            A new SQLite connection object.
        """
        return sqlite3.connect(self.db_path)

    def run_latency_test(self) -> None:
        """Performs a latency test via ping and stores the result.

        This method pings the configured ``ping_target`` using the system
        ``ping`` command, parses the latency in milliseconds, and inserts a
        row into ``latency_log``.
        """
        timestamp = datetime.now().isoformat(timespec="seconds")
        logging.info("Running latency test against %s", self.ping_target)
        try:
            latency_ms = self._ping(self.ping_target)
            success = latency_ms is not None
        except Exception:  # pragma: no cover - defensive logging
            logging.exception("Latency test failed with an unexpected error")
            latency_ms = None
            success = False

        with self._lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    """
                    INSERT INTO latency_log (timestamp, target, latency_ms, success)
                    VALUES (?, ?, ?, ?)
                    """,
                    (timestamp, self.ping_target, latency_ms, 1 if success else 0),
                )
                conn.commit()
        logging.info("Latency test recorded: success=%s latency_ms=%s", success, latency_ms)

    def run_bandwidth_test(self) -> None:
        """Performs a bandwidth test via speedtest-cli and stores the result.

        This method uses the ``speedtest`` module (from ``speedtest-cli``) to
        measure download and upload speeds. Results are stored in the
        ``bandwidth_log`` table.
        """
        timestamp = datetime.now().isoformat(timespec="seconds")
        logging.info("Running bandwidth test (this may take some time)...")

        download_mbps: Optional[float]
        upload_mbps: Optional[float]
        ping_ms: Optional[float]
        server_name: Optional[str]
        server_sponsor: Optional[str]

        try:
            st = speedtest.Speedtest()
            st.get_best_server()
            download_bps = st.download()
            upload_bps = st.upload()
            download_mbps = download_bps / 1_000_000.0
            upload_mbps = upload_bps / 1_000_000.0
            ping_ms = float(st.results.ping) if st.results.ping is not None else None
            server = st.results.server or {}
            server_name = server.get("name")
            server_sponsor = server.get("sponsor")
        except Exception:  # pragma: no cover - defensive logging
            logging.exception("Bandwidth test failed with an unexpected error")
            download_mbps = None
            upload_mbps = None
            ping_ms = None
            server_name = None
            server_sponsor = None

        with self._lock:
            with self._get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    """
                    INSERT INTO bandwidth_log (
                        timestamp,
                        download_mbps,
                        upload_mbps,
                        ping_ms,
                        server_name,
                        server_sponsor
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        timestamp,
                        download_mbps,
                        upload_mbps,
                        ping_ms,
                        server_name,
                        server_sponsor,
                    ),
                )
                conn.commit()
        logging.info(
            "Bandwidth test recorded: download=%.3f Mbps upload=%.3f Mbps",
            download_mbps or -1.0,
            upload_mbps or -1.0,
        )

    def fetch_latency_since(self, since: datetime) -> List[LatencySample]:
        """Fetches latency samples from the database since a timestamp.

        Args:
            since: Only samples with timestamps greater than or equal to this
                datetime are returned (local time).

        Returns:
            A list of ``LatencySample`` instances ordered by timestamp.
        """
        since_str = since.isoformat(timespec="seconds")
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT timestamp, target, latency_ms, success
                FROM latency_log
                WHERE timestamp >= ?
                ORDER BY timestamp ASC
                """,
                (since_str,),
            )
            rows = cursor.fetchall()
        samples: List[LatencySample] = []
        for ts, target, latency_ms, success in rows:
            samples.append(
                LatencySample(
                    timestamp=ts,
                    target=target,
                    latency_ms=float(latency_ms) if latency_ms is not None else None,
                    success=bool(success),
                )
            )
        return samples

    def fetch_bandwidth_since(self, since: datetime) -> List[BandwidthSample]:
        """Fetches bandwidth samples from the database since a timestamp.

        Args:
            since: Only samples with timestamps greater than or equal to this
                datetime are returned (local time).

        Returns:
            A list of ``BandwidthSample`` instances ordered by timestamp.
        """
        since_str = since.isoformat(timespec="seconds")
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT
                    timestamp,
                    download_mbps,
                    upload_mbps,
                    ping_ms,
                    server_name,
                    server_sponsor
                FROM bandwidth_log
                WHERE timestamp >= ?
                ORDER BY timestamp ASC
                """,
                (since_str,),
            )
            rows = cursor.fetchall()
        samples: List[BandwidthSample] = []
        for ts, download_mbps, upload_mbps, ping_ms, server_name, server_sponsor in rows:
            samples.append(
                BandwidthSample(
                    timestamp=ts,
                    download_mbps=float(download_mbps) if download_mbps is not None else None,
                    upload_mbps=float(upload_mbps) if upload_mbps is not None else None,
                    ping_ms=float(ping_ms) if ping_ms is not None else None,
                    server_name=server_name,
                    server_sponsor=server_sponsor,
                )
            )
        return samples

    def generate_daily_report(self, target_date: date) -> Path:
        """Generates an HTML report and charts for a single day.

        Args:
            target_date: The calendar date for which to generate the report.
                The report covers the period from 00:00:00 to 23:59:59 in
                local time for that date.

        Returns:
            The filesystem path to the generated HTML report.
        """
        start_dt = datetime.combine(target_date, datetime.min.time())
        end_dt = start_dt + timedelta(days=1)

        latency_samples = self._fetch_latency_between(start_dt, end_dt)
        bandwidth_samples = self._fetch_bandwidth_between(start_dt, end_dt)

        latency_chart = self._plot_latency(latency_samples, f"latency_{target_date:%Y%m%d}.png", title=f"Latency on {target_date.isoformat()}")
        download_chart, upload_chart = self._plot_bandwidth(
            bandwidth_samples,
            f"bandwidth_download_{target_date:%Y%m%d}.png",
            f"bandwidth_upload_{target_date:%Y%m%d}.png",
            title_prefix=f"Bandwidth on {target_date.isoformat()}",
        )

        report_path = self.logs_dir / f"daily_{target_date:%Y%m%d}.html"
        html = self._render_daily_html(
            target_date=target_date,
            latency_samples=latency_samples,
            bandwidth_samples=bandwidth_samples,
            latency_chart=latency_chart.name,
            download_chart=download_chart.name,
            upload_chart=upload_chart.name,
        )
        report_path.write_text(html, encoding="utf-8")
        logging.info("Generated daily report at %s", report_path)
        return report_path

    def generate_weekly_report(self, end_date: date) -> Path:
        """Generates an HTML report and charts for a 7-day period.

        Args:
            end_date: The final date (inclusive) of the reporting period. The
                report covers the 7-day window ending on this date.

        Returns:
            The filesystem path to the generated weekly HTML report.
        """
        start_date = end_date - timedelta(days=6)
        start_dt = datetime.combine(start_date, datetime.min.time())
        end_dt = datetime.combine(end_date + timedelta(days=1), datetime.min.time())

        latency_samples = self._fetch_latency_between(start_dt, end_dt)
        bandwidth_samples = self._fetch_bandwidth_between(start_dt, end_dt)

        latency_chart = self._plot_latency(
            latency_samples,
            f"weekly_latency_{start_date:%Y%m%d}_{end_date:%Y%m%d}.png",
            title=f"Latency from {start_date.isoformat()} to {end_date.isoformat()}",
        )
        download_chart, upload_chart = self._plot_bandwidth(
            bandwidth_samples,
            f"weekly_bandwidth_download_{start_date:%Y%m%d}_{end_date:%Y%m%d}.png",
            f"weekly_bandwidth_upload_{start_date:%Y%m%d}_{end_date:%Y%m%d}.png",
            title_prefix=f"Bandwidth from {start_date.isoformat()} to {end_date.isoformat()}",
        )

        report_path = self.logs_dir / f"weekly_{start_date:%Y%m%d}_{end_date:%Y%m%d}.html"
        html = self._render_weekly_html(
            start_date=start_date,
            end_date=end_date,
            latency_samples=latency_samples,
            bandwidth_samples=bandwidth_samples,
            latency_chart=latency_chart.name,
            download_chart=download_chart.name,
            upload_chart=upload_chart.name,
        )
        report_path.write_text(html, encoding="utf-8")
        logging.info("Generated weekly report at %s", report_path)
        return report_path

    def _fetch_latency_between(self, start: datetime, end: datetime) -> List[LatencySample]:
        """Fetches latency samples between two datetimes.

        Args:
            start: Inclusive lower bound of the time range.
            end: Exclusive upper bound of the time range.

        Returns:
            A list of latency samples ordered by timestamp.
        """
        start_str = start.isoformat(timespec="seconds")
        end_str = end.isoformat(timespec="seconds")
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT timestamp, target, latency_ms, success
                FROM latency_log
                WHERE timestamp >= ? AND timestamp < ?
                ORDER BY timestamp ASC
                """,
                (start_str, end_str),
            )
            rows = cursor.fetchall()
        samples: List[LatencySample] = []
        for ts, target, latency_ms, success in rows:
            samples.append(
                LatencySample(
                    timestamp=ts,
                    target=target,
                    latency_ms=float(latency_ms) if latency_ms is not None else None,
                    success=bool(success),
                )
            )
        return samples

    def _fetch_bandwidth_between(self, start: datetime, end: datetime) -> List[BandwidthSample]:
        """Fetches bandwidth samples between two datetimes.

        Args:
            start: Inclusive lower bound of the time range.
            end: Exclusive upper bound of the time range.

        Returns:
            A list of bandwidth samples ordered by timestamp.
        """
        start_str = start.isoformat(timespec="seconds")
        end_str = end.isoformat(timespec="seconds")
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT
                    timestamp,
                    download_mbps,
                    upload_mbps,
                    ping_ms,
                    server_name,
                    server_sponsor
                FROM bandwidth_log
                WHERE timestamp >= ? AND timestamp < ?
                ORDER BY timestamp ASC
                """,
                (start_str, end_str),
            )
            rows = cursor.fetchall()
        samples: List[BandwidthSample] = []
        for ts, download_mbps, upload_mbps, ping_ms, server_name, server_sponsor in rows:
            samples.append(
                BandwidthSample(
                    timestamp=ts,
                    download_mbps=float(download_mbps) if download_mbps is not None else None,
                    upload_mbps=float(upload_mbps) if upload_mbps is not None else None,
                    ping_ms=float(ping_ms) if ping_ms is not None else None,
                    server_name=server_name,
                    server_sponsor=server_sponsor,
                )
            )
        return samples

    def _plot_latency(self, samples: List[LatencySample], filename: str, title: str) -> Path:
        """Generates a latency time-series chart.

        Args:
            samples: List of latency samples to plot.
            filename: Filename for the output PNG, placed in ``images_dir``.
            title: Title for the chart.

        Returns:
            The full path to the generated PNG file.
        """
        path = self.images_dir / filename
        if not samples:
            logging.warning("No latency samples available for chart %s", filename)
            return path

        times = [datetime.fromisoformat(s.timestamp) for s in samples]
        values = [s.latency_ms if s.latency_ms is not None else float("nan") for s in samples]

        plt.figure(figsize=(10, 4))
        plt.plot(times, values, marker="o")
        plt.title(title)
        plt.xlabel("Time")
        plt.ylabel("Latency (ms)")
        plt.grid(True)
        plt.tight_layout()
        plt.savefig(path)
        plt.close()
        logging.debug("Saved latency chart to %s", path)
        return path

    def _plot_bandwidth(
        self,
        samples: List[BandwidthSample],
        download_filename: str,
        upload_filename: str,
        title_prefix: str,
    ) -> tuple[Path, Path]:
        """Generates download and upload bandwidth charts.

        Args:
            samples: List of bandwidth samples to plot.
            download_filename: Filename for the download chart PNG.
            upload_filename: Filename for the upload chart PNG.
            title_prefix: Prefix for chart titles.

        Returns:
            A tuple of paths to the download and upload chart PNG files.
        """
        download_path = self.images_dir / download_filename
        upload_path = self.images_dir / upload_filename
        if not samples:
            logging.warning("No bandwidth samples available for charts %s and %s", download_filename, upload_filename)
            return download_path, upload_path

        times = [datetime.fromisoformat(s.timestamp) for s in samples]
        download_values = [s.download_mbps if s.download_mbps is not None else float("nan") for s in samples]
        upload_values = [s.upload_mbps if s.upload_mbps is not None else float("nan") for s in samples]

        # Download chart
        plt.figure(figsize=(10, 4))
        plt.plot(times, download_values, marker="o")
        plt.title(f"{title_prefix} - Download")
        plt.xlabel("Time")
        plt.ylabel("Download (Mbps)")
        plt.grid(True)
        plt.tight_layout()
        plt.savefig(download_path)
        plt.close()
        logging.debug("Saved download bandwidth chart to %s", download_path)

        # Upload chart
        plt.figure(figsize=(10, 4))
        plt.plot(times, upload_values, marker="o")
        plt.title(f"{title_prefix} - Upload")
        plt.xlabel("Time")
        plt.ylabel("Upload (Mbps)")
        plt.grid(True)
        plt.tight_layout()
        plt.savefig(upload_path)
        plt.close()
        logging.debug("Saved upload bandwidth chart to %s", upload_path)

        return download_path, upload_path

    def _render_daily_html(
        self,
        target_date: date,
        latency_samples: List[LatencySample],
        bandwidth_samples: List[BandwidthSample],
        latency_chart: str,
        download_chart: str,
        upload_chart: str,
    ) -> str:
        """Renders the daily HTML report as a string.

        Args:
            target_date: Date for the report.
            latency_samples: Latency samples for the day.
            bandwidth_samples: Bandwidth samples for the day.
            latency_chart: Filename of the latency chart PNG.
            download_chart: Filename of the download chart PNG.
            upload_chart: Filename of the upload chart PNG.

        Returns:
            HTML string representing the daily report.
        """
        latency_successes = [s for s in latency_samples if s.success and s.latency_ms is not None]
        latency_failures = [s for s in latency_samples if not s.success]

        avg_latency = (
            sum(s.latency_ms for s in latency_successes if s.latency_ms is not None) / len(latency_successes)
            if latency_successes
            else None
        )
        max_latency = max((s.latency_ms for s in latency_successes if s.latency_ms is not None), default=None)
        min_latency = min((s.latency_ms for s in latency_successes if s.latency_ms is not None), default=None)

        avg_download = (
            sum(s.download_mbps for s in bandwidth_samples if s.download_mbps is not None) / len(bandwidth_samples)
            if bandwidth_samples
            else None
        )
        avg_upload = (
            sum(s.upload_mbps for s in bandwidth_samples if s.upload_mbps is not None) / len(bandwidth_samples)
            if bandwidth_samples
            else None
        )

        html = f"""<!DOCTYPE html>
<html lang=\"en\">
<head>
  <meta charset=\"utf-8\" />
  <title>Daily Network Report - {target_date.isoformat()}</title>
  <style>
    body {{ font-family: system-ui, -apple-system, BlinkMacSystemFont, \"Segoe UI\", sans-serif; margin: 2rem; }}
    h1, h2 {{ color: #333; }}
    table {{ border-collapse: collapse; margin-bottom: 1.5rem; }}
    th, td {{ border: 1px solid #ccc; padding: 0.4rem 0.6rem; text-align: left; }}
    th {{ background-color: #f0f0f0; }}
    .charts img {{ max-width: 100%; height: auto; margin-bottom: 1rem; }}
    .meta {{ color: #666; font-size: 0.9rem; }}
  </style>
</head>
<body>
  <h1>Daily Network Report</h1>
  <p class=\"meta\">Date: {target_date.isoformat()}</p>

  <h2>Latency Summary</h2>
  <table>
    <tr><th>Total tests</th><td>{len(latency_samples)}</td></tr>
    <tr><th>Successful tests</th><td>{len(latency_successes)}</td></tr>
    <tr><th>Failed tests</th><td>{len(latency_failures)}</td></tr>
    <tr><th>Average latency (ms)</th><td>{avg_latency:.2f if avg_latency is not None else \"N/A\"}</td></tr>
    <tr><th>Min latency (ms)</th><td>{min_latency:.2f if min_latency is not None else \"N/A\"}</td></tr>
    <tr><th>Max latency (ms)</th><td>{max_latency:.2f if max_latency is not None else \"N/A\"}</td></tr>
  </table>

  <h2>Bandwidth Summary</h2>
  <table>
    <tr><th>Total tests</th><td>{len(bandwidth_samples)}</td></tr>
    <tr><th>Average download (Mbps)</th><td>{avg_download:.2f if avg_download is not None else \"N/A\"}</td></tr>
    <tr><th>Average upload (Mbps)</th><td>{avg_upload:.2f if avg_upload is not None else \"N/A\"}</td></tr>
  </table>

  <div class=\"charts\">
    <h2>Charts</h2>
    <h3>Latency</h3>
    <img src=\"images/{latency_chart}\" alt=\"Latency chart\" />
    <h3>Download Speed</h3>
    <img src=\"images/{download_chart}\" alt=\"Download speed chart\" />
    <h3>Upload Speed</h3>
    <img src=\"images/{upload_chart}\" alt=\"Upload speed chart\" />
  </div>
</body>
</html>
"""
        return html

    def _render_weekly_html(
        self,
        start_date: date,
        end_date: date,
        latency_samples: List[LatencySample],
        bandwidth_samples: List[BandwidthSample],
        latency_chart: str,
        download_chart: str,
        upload_chart: str,
    ) -> str:
        """Renders the weekly HTML report as a string.

        Args:
            start_date: First date of the reporting window.
            end_date: Last date of the reporting window.
            latency_samples: Latency samples for the period.
            bandwidth_samples: Bandwidth samples for the period.
            latency_chart: Filename of the latency chart PNG.
            download_chart: Filename of the download chart PNG.
            upload_chart: Filename of the upload chart PNG.

        Returns:
            HTML string representing the weekly report.
        """
        latency_successes = [s for s in latency_samples if s.success and s.latency_ms is not None]
        latency_failures = [s for s in latency_samples if not s.success]

        avg_latency = (
            sum(s.latency_ms for s in latency_successes if s.latency_ms is not None) / len(latency_successes)
            if latency_successes
            else None
        )

        avg_download = (
            sum(s.download_mbps for s in bandwidth_samples if s.download_mbps is not None) / len(bandwidth_samples)
            if bandwidth_samples
            else None
        )
        avg_upload = (
            sum(s.upload_mbps for s in bandwidth_samples if s.upload_mbps is not None) / len(bandwidth_samples)
            if bandwidth_samples
            else None
        )

        html = f"""<!DOCTYPE html>
<html lang=\"en\">
<head>
  <meta charset=\"utf-8\" />
  <title>Weekly Network Report - {start_date.isoformat()} to {end_date.isoformat()}</title>
  <style>
    body {{ font-family: system-ui, -apple-system, BlinkMacSystemFont, \"Segoe UI\", sans-serif; margin: 2rem; }}
    h1, h2 {{ color: #333; }}
    table {{ border-collapse: collapse; margin-bottom: 1.5rem; }}
    th, td {{ border: 1px solid #ccc; padding: 0.4rem 0.6rem; text-align: left; }}
    th {{ background-color: #f0f0f0; }}
    .charts img {{ max-width: 100%; height: auto; margin-bottom: 1rem; }}
    .meta {{ color: #666; font-size: 0.9rem; }}
  </style>
</head>
<body>
  <h1>Weekly Network Report</h1>
  <p class=\"meta\">Period: {start_date.isoformat()} to {end_date.isoformat()}</p>

  <h2>Latency Summary</h2>
  <table>
    <tr><th>Total tests</th><td>{len(latency_samples)}</td></tr>
    <tr><th>Successful tests</th><td>{len(latency_successes)}</td></tr>
    <tr><th>Failed tests</th><td>{len(latency_failures)}</td></tr>
    <tr><th>Average latency (ms)</th><td>{avg_latency:.2f if avg_latency is not None else \"N/A\"}</td></tr>
  </table>

  <h2>Bandwidth Summary</h2>
  <table>
    <tr><th>Total tests</th><td>{len(bandwidth_samples)}</td></tr>
    <tr><th>Average download (Mbps)</th><td>{avg_download:.2f if avg_download is not None else \"N/A\"}</td></tr>
    <tr><th>Average upload (Mbps)</th><td>{avg_upload:.2f if avg_upload is not None else \"N/A\"}</td></tr>
  </table>

  <div class=\"charts\">
    <h2>Charts</h2>
    <h3>Latency</h3>
    <img src=\"images/{latency_chart}\" alt=\"Latency chart\" />
    <h3>Download Speed</h3>
    <img src=\"images/{download_chart}\" alt=\"Download speed chart\" />
    <h3>Upload Speed</h3>
    <img src=\"images/{upload_chart}\" alt=\"Upload speed chart\" />
  </div>
</body>
</html>
"""
        return html

    @staticmethod
    def _ping(target: str) -> Optional[float]:
        """Runs the system ping command once and returns latency in ms.

        Args:
            target: Hostname or IP address to ping.

        Returns:
            The measured latency in milliseconds, or None if the ping failed
            or the latency could not be parsed.
        """
        system = platform.system().lower()
        if system == "windows":
            cmd = ["ping", "-n", "1", "-w", "1000", target]
        else:
            # On Linux/macOS: -c 1 (single packet), -W 1 (1 second timeout)
            cmd = ["ping", "-c", "1", "-W", "1", target]

        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                check=False,
            )
        except FileNotFoundError:
            logging.error("ping command not found; ensure it is installed and on PATH")
            return None

        if completed.returncode != 0:
            logging.warning("Ping command failed with return code %s", completed.returncode)
            return None

        output = completed.stdout
        # Try to parse the first occurrence of 'time=' in the output.
        lower_output = output.lower()
        idx = lower_output.find("time=")
        if idx == -1:
            logging.warning("Could not find latency in ping output: %s", output)
            return None

        # Extract number after 'time=' until we hit a non-digit/non-dot.
        i = idx + len("time=")
        num_str = ""
        while i < len(output) and (output[i].isdigit() or output[i] == "."):
            num_str += output[i]
            i += 1

        if not num_str:
            logging.warning("Failed to parse latency value from ping output: %s", output)
            return None

        try:
            latency_ms = float(num_str)
        except ValueError:
            logging.warning("Invalid latency value in ping output: %s", num_str)
            return None

        return latency_ms


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang=\"en\">
<head>
  <meta charset=\"utf-8\" />
  <title>Network Monitor Dashboard</title>
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" />
  <style>
    :root {
      --bg: #0f172a;
      --card-bg: #020617;
      --accent: #22c55e;
      --accent-soft: rgba(34, 197, 94, 0.15);
      --text: #e5e7eb;
      --muted: #9ca3af;
      --border: #1f2937;
    }

    * { box-sizing: border-box; }

    body {
      margin: 0;
      font-family: system-ui, -apple-system, BlinkMacSystemFont, \"Segoe UI\", sans-serif;
      background: radial-gradient(circle at top, #1f2937 0, #020617 45%, #020617 100%);
      color: var(--text);
      min-height: 100vh;
    }

    .shell {
      max-width: 1200px;
      margin: 0 auto;
      padding: 1.5rem 1.5rem 3rem;
    }

    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 1.5rem;
      gap: 1rem;
    }

    .title {
      display: flex;
      flex-direction: column;
      gap: 0.25rem;
    }

    h1 {
      font-size: 1.6rem;
      letter-spacing: 0.02em;
      margin: 0;
      display: flex;
      align-items: center;
      gap: 0.5rem;
    }

    h1 span.badge {
      font-size: 0.75rem;
      text-transform: uppercase;
      letter-spacing: 0.12em;
      padding: 0.1rem 0.5rem;
      border-radius: 999px;
      background: rgba(34, 197, 94, 0.16);
      border: 1px solid rgba(34, 197, 94, 0.35);
      color: var(--accent);
    }

    p.subtitle {
      margin: 0;
      font-size: 0.9rem;
      color: var(--muted);
    }

    .pill-row {
      display: flex;
      flex-wrap: wrap;
      gap: 0.5rem;
      font-size: 0.75rem;
      color: var(--muted);
      margin-top: 0.35rem;
    }

    .pill {
      border-radius: 999px;
      padding: 0.1rem 0.65rem;
      border: 1px solid rgba(148, 163, 184, 0.35);
      background: rgba(15, 23, 42, 0.85);
    }

    .pill strong {
      color: var(--text);
      font-weight: 600;
    }

    .pill.green {
      border-color: rgba(34, 197, 94, 0.35);
      color: var(--accent);
      background: rgba(22, 163, 74, 0.1);
    }

    main {
      display: grid;
      grid-template-columns: minmax(0, 2fr) minmax(0, 1.3fr);
      gap: 1rem;
    }

    @media (max-width: 880px) {
      main { grid-template-columns: minmax(0, 1fr); }
    }

    .card {
      background: radial-gradient(circle at top left, rgba(34, 197, 94, 0.08), transparent 52%),
                  radial-gradient(circle at bottom right, rgba(59, 130, 246, 0.12), transparent 55%),
                  var(--card-bg);
      border-radius: 1rem;
      border: 1px solid var(--border);
      padding: 1rem 1rem 1.1rem;
      box-shadow: 0 18px 55px rgba(15, 23, 42, 0.9);
    }

    .card h2 {
      margin: 0 0 0.4rem;
      font-size: 0.95rem;
      text-transform: uppercase;
      letter-spacing: 0.12em;
      color: var(--muted);
    }

    .card h3 {
      margin: 0.5rem 0 0.35rem;
      font-size: 0.9rem;
      color: var(--muted);
    }

    .metrics-grid {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 0.75rem;
      margin-top: 0.6rem;
      margin-bottom: 0.5rem;
    }

    .metric {
      padding: 0.6rem 0.7rem;
      border-radius: 0.85rem;
      border: 1px solid rgba(148, 163, 184, 0.4);
      background: radial-gradient(circle at top, rgba(15, 23, 42, 0.6), rgba(15, 23, 42, 0.96));
    }

    .metric-label {
      font-size: 0.75rem;
      color: var(--muted);
    }

    .metric-value {
      font-size: 1.1rem;
      font-weight: 600;
      margin-top: 0.15rem;
    }

    .metric-tag {
      margin-top: 0.15rem;
      font-size: 0.7rem;
      color: var(--muted);
    }

    .status-good {
      color: var(--accent);
    }

    .status-bad {
      color: #f97373;
    }

    .chart-wrap {
      margin-top: 0.3rem;
      border-radius: 0.9rem;
      padding: 0.65rem 0.7rem 0.4rem;
      border: 1px solid rgba(15, 23, 42, 0.9);
      background: radial-gradient(circle at top left, rgba(15, 23, 42, 0.95), rgba(15, 23, 42, 0.98));
    }

    canvas { width: 100% !important; height: 220px !important; }

    .reports-list {
      display: flex;
      flex-direction: column;
      gap: 0.3rem;
      margin-top: 0.4rem;
      max-height: 260px;
      overflow-y: auto;
      padding-right: 0.25rem;
    }

    .report-item {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 0.45rem 0.6rem;
      border-radius: 0.7rem;
      border: 1px solid rgba(55, 65, 81, 0.9);
      background: rgba(15, 23, 42, 0.95);
      font-size: 0.8rem;
      cursor: pointer;
      transition: transform 0.1s ease, box-shadow 0.1s ease, border-color 0.1s ease, background 0.1s ease;
    }

    .report-item:hover {
      transform: translateY(-1px);
      border-color: rgba(34, 197, 94, 0.7);
      box-shadow: 0 14px 35px rgba(15, 23, 42, 0.9);
      background: linear-gradient(90deg, rgba(22, 163, 74, 0.08), rgba(15, 23, 42, 0.98));
    }

    .report-name { font-weight: 500; }
    .report-meta { color: var(--muted); font-size: 0.75rem; }

    .status-dot {
      width: 8px;
      height: 8px;
      border-radius: 999px;
      margin-right: 0.4rem;
    }

    .status-dot.green { background: var(--accent); }
    .status-dot.red { background: #f97373; }

    .status-row {
      display: inline-flex;
      align-items: center;
      font-size: 0.75rem;
      color: var(--muted);
      gap: 0.2rem;
    }

    .footer {
      margin-top: 1.5rem;
      font-size: 0.75rem;
      color: var(--muted);
      text-align: right;
    }
  </style>
  <script src=\"https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js\" integrity=\"sha256-BKpR+oj7NwqZ1bz4KoT5ZFWNsEl0nCkStfBFKIQVIZQ=\" crossorigin=\"anonymous\"></script>
</head>
<body>
  <div class=\"shell\">
    <header>
      <div class=\"title\">
        <h1>
          <span>Network Monitor</span>
          <span class=\"badge\">Live</span>
        </h1>
        <p class=\"subtitle\">Latency &amp; bandwidth telemetry from this office host.</p>
        <div class=\"pill-row\">
          <span class=\"pill\"><strong>Ping target:</strong> <span id=\"pingTarget\">&mdash;</span></span>
          <span class=\"pill\"><strong>Latency:</strong> every <span id=\"latencyInterval\">&mdash;</span> min</span>
          <span class=\"pill\"><strong>Bandwidth:</strong> every <span id=\"bandwidthInterval\">&mdash;</span> min</span>
        </div>
      </div>
      <div class=\"status-row\">
        <span class=\"status-dot green\"></span>
        <span id=\"heartbeat\">Scheduler active</span>
      </div>
    </header>

    <main>
      <section class=\"card\">
        <h2>Latency &amp; Bandwidth</h2>
        <div class=\"metrics-grid\">
          <div class=\"metric\">
            <div class=\"metric-label\">Latest latency</div>
            <div class=\"metric-value status-good\" id=\"latencyValue\">&mdash;</div>
            <div class=\"metric-tag\" id=\"latencyTime\">&nbsp;</div>
          </div>
          <div class=\"metric\">
            <div class=\"metric-label\">Download</div>
            <div class=\"metric-value\" id=\"downloadValue\">&mdash;</div>
            <div class=\"metric-tag\" id=\"downloadTime\">&nbsp;</div>
          </div>
          <div class=\"metric\">
            <div class=\"metric-label\">Upload</div>
            <div class=\"metric-value\" id=\"uploadValue\">&mdash;</div>
            <div class=\"metric-tag\" id=\"uploadTime\">&nbsp;</div>
          </div>
        </div>

        <div class=\"chart-wrap\">
          <h3>Latency (last 24h)</h3>
          <canvas id=\"latencyChart\"></canvas>
        </div>

        <div class=\"chart-wrap\" style=\"margin-top:0.7rem;\">
          <h3>Bandwidth (last 24h)</h3>
          <canvas id=\"bandwidthChart\"></canvas>
        </div>
      </section>

      <section class=\"card\">
        <h2>Reports</h2>
        <h3>Daily</h3>
        <div id=\"dailyReports\" class=\"reports-list\"></div>

        <h3 style=\"margin-top:0.7rem;\">Weekly</h3>
        <div id=\"weeklyReports\" class=\"reports-list\"></div>
      </section>
    </main>

    <div class=\"footer\">Data is stored locally on this host in a SQLite database and HTML reports under <code>./logs</code>.</div>
  </div>

  <script>
    const latencyCtx = document.getElementById('latencyChart').getContext('2d');
    const bandwidthCtx = document.getElementById('bandwidthChart').getContext('2d');

    let latencyChart;
    let bandwidthChart;

    async function fetchJSON(url) {
      const res = await fetch(url, { cache: 'no-store' });
      if (!res.ok) throw new Error('Request failed: ' + res.status);
      return res.json();
    }

    function formatTime(ts) {
      if (!ts) return '\u2014';
      const d = new Date(ts);
      if (Number.isNaN(d.getTime())) return ts;
      return d.toLocaleString();
    }

    function formatMbps(v) {
      if (v === null || v === undefined) return '\u2014';
      return v.toFixed(1) + ' Mbps';
    }

    function formatMs(v) {
      if (v === null || v === undefined) return '\u2014';
      return v.toFixed(1) + ' ms';
    }

    function initLatencyChart(labels, data) {
      if (latencyChart) latencyChart.destroy();
      latencyChart = new Chart(latencyCtx, {
        type: 'line',
        data: {
          labels,
          datasets: [{
            label: 'Latency (ms)',
            data,
            tension: 0.25,
            fill: false,
          }],
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          scales: {
            x: {
              ticks: { maxTicksLimit: 6 },
            },
            y: {
              beginAtZero: false,
            },
          },
          plugins: { legend: { display: false } },
        },
      });
    }

    function initBandwidthChart(labels, downloads, uploads) {
      if (bandwidthChart) bandwidthChart.destroy();
      bandwidthChart = new Chart(bandwidthCtx, {
        type: 'line',
        data: {
          labels,
          datasets: [
            { label: 'Download (Mbps)', data: downloads, tension: 0.25, fill: false },
            { label: 'Upload (Mbps)', data: uploads, tension: 0.25, fill: false },
          ],
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          scales: {
            x: { ticks: { maxTicksLimit: 6 } },
            y: { beginAtZero: true },
          },
        },
      });
    }

    async function refreshMetrics() {
      try {
        const [latency, bandwidth, meta, reports] = await Promise.all([
          fetchJSON('/api/latency?hours=24'),
          fetchJSON('/api/bandwidth?hours=24'),
          fetchJSON('/api/meta'),
          fetchJSON('/api/reports'),
        ]);

        // Meta / header
        document.getElementById('pingTarget').textContent = meta.ping_target;
        document.getElementById('latencyInterval').textContent = meta.latency_interval_min;
        document.getElementById('bandwidthInterval').textContent = meta.bandwidth_interval_min;

        // Latest latency
        if (latency.length) {
          const last = latency[latency.length - 1];
          document.getElementById('latencyValue').textContent = last.success ? formatMs(last.latency_ms) : 'Failed';
          document.getElementById('latencyValue').className = 'metric-value ' + (last.success ? 'status-good' : 'status-bad');
          document.getElementById('latencyTime').textContent = formatTime(last.timestamp);
        }

        // Latest bandwidth
        if (bandwidth.length) {
          const last = bandwidth[bandwidth.length - 1];
          document.getElementById('downloadValue').textContent = formatMbps(last.download_mbps);
          document.getElementById('uploadValue').textContent = formatMbps(last.upload_mbps);
          const ts = formatTime(last.timestamp);
          document.getElementById('downloadTime').textContent = ts;
          document.getElementById('uploadTime').textContent = ts;
        }

        // Charts
        const latencyLabels = latency.map(s => formatTime(s.timestamp));
        const latencyValues = latency.map(s => s.latency_ms);
        initLatencyChart(latencyLabels, latencyValues);

        const bandwidthLabels = bandwidth.map(s => formatTime(s.timestamp));
        const downloads = bandwidth.map(s => s.download_mbps);
        const uploads = bandwidth.map(s => s.upload_mbps);
        initBandwidthChart(bandwidthLabels, downloads, uploads);

        // Reports
        const dailyContainer = document.getElementById('dailyReports');
        const weeklyContainer = document.getElementById('weeklyReports');
        dailyContainer.innerHTML = '';
        weeklyContainer.innerHTML = '';

        reports.daily.forEach(r => {
          const div = document.createElement('div');
          div.className = 'report-item';
          div.innerHTML = `<div><div class="report-name">${r.name}</div><div class="report-meta">${r.modified}</div></div><div>↗</div>`;
          div.addEventListener('click', () => window.open(`/reports/${encodeURIComponent(r.path)}`, '_blank'));
          dailyContainer.appendChild(div);
        });

        reports.weekly.forEach(r => {
          const div = document.createElement('div');
          div.className = 'report-item';
          div.innerHTML = `<div><div class="report-name">${r.name}</div><div class="report-meta">${r.modified}</div></div><div>↗</div>`;
          div.addEventListener('click', () => window.open(`/reports/${encodeURIComponent(r.path)}`, '_blank'));
          weeklyContainer.appendChild(div);
        });

        // Heartbeat animation
        const hb = document.getElementById('heartbeat');
        hb.textContent = 'Scheduler active · ' + new Date().toLocaleTimeString();
      } catch (err) {
        console.error('Failed to refresh metrics', err);
        const hb = document.getElementById('heartbeat');
        hb.textContent = 'Dashboard error; check server logs';
      }
    }

    refreshMetrics();
    setInterval(refreshMetrics, 15_000);
  </script>
</body>
</html>
"""


def create_app(monitor: NetworkMonitor, latency_interval_min: int, bandwidth_interval_min: int) -> Flask:
    """Creates and configures the Flask application for the dashboard.

    Args:
        monitor: The ``NetworkMonitor`` instance to use for data access.
        latency_interval_min: Configured latency test interval, in minutes.
        bandwidth_interval_min: Configured bandwidth test interval, in minutes.

    Returns:
        A configured Flask application.
    """
    app = Flask(__name__)

    @app.route("/")
    def index() -> Response:
        """Serves the dashboard HTML page."""
        return Response(DASHBOARD_HTML, mimetype="text/html")

    @app.route("/api/meta")
    def api_meta() -> Any:
        """Returns basic configuration and meta information for the UI."""
        return jsonify(
            {
                "ping_target": monitor.ping_target,
                "latency_interval_min": latency_interval_min,
                "bandwidth_interval_min": bandwidth_interval_min,
            }
        )

    @app.route("/api/latency")
    def api_latency() -> Any:
        """Returns latency samples as JSON.

        Query parameters:
            hours: Optional integer number of hours back from now to include
                (default: 24).
        """
        hours_str = request.args.get("hours", "24")
        try:
            hours = max(1, int(hours_str))
        except ValueError:
            hours = 24
        since = datetime.now() - timedelta(hours=hours)
        samples = monitor.fetch_latency_since(since)
        return jsonify(
            [
                {
                    "timestamp": s.timestamp,
                    "target": s.target,
                    "latency_ms": s.latency_ms,
                    "success": s.success,
                }
                for s in samples
            ]
        )

    @app.route("/api/bandwidth")
    def api_bandwidth() -> Any:
        """Returns bandwidth samples as JSON.

        Query parameters:
            hours: Optional integer number of hours back from now to include
                (default: 24).
        """
        hours_str = request.args.get("hours", "24")
        try:
            hours = max(1, int(hours_str))
        except ValueError:
            hours = 24
        since = datetime.now() - timedelta(hours=hours)
        samples = monitor.fetch_bandwidth_since(since)
        return jsonify(
            [
                {
                    "timestamp": s.timestamp,
                    "download_mbps": s.download_mbps,
                    "upload_mbps": s.upload_mbps,
                    "ping_ms": s.ping_ms,
                    "server_name": s.server_name,
                    "server_sponsor": s.server_sponsor,
                }
                for s in samples
            ]
        )

    @app.route("/api/reports")
    def api_reports() -> Any:
        """Lists available daily and weekly reports.

        Returns:
            JSON object with ``daily`` and ``weekly`` lists of reports with
            their name, path, and last modified timestamp as a human-readable
            string.
        """
        daily_reports: List[Dict[str, str]] = []
        weekly_reports: List[Dict[str, str]] = []

        for path in sorted(monitor.logs_dir.glob("daily_*.html")):
            mtime = datetime.fromtimestamp(path.stat().st_mtime).isoformat(sep=" ", timespec="seconds")
            daily_reports.append({"name": path.name, "path": path.name, "modified": mtime})

        for path in sorted(monitor.logs_dir.glob("weekly_*.html")):
            mtime = datetime.fromtimestamp(path.stat().st_mtime).isoformat(sep=" ", timespec="seconds")
            weekly_reports.append({"name": path.name, "path": path.name, "modified": mtime})

        return jsonify({"daily": daily_reports, "weekly": weekly_reports})

    @app.route("/reports/<path:filename>")
    def get_report(filename: str) -> Any:
        """Serves generated HTML reports and chart images from the logs directory.

        Args:
            filename: Path of the file relative to ``logs_dir`` (may include the
                ``images/`` subdirectory).

        Returns:
            A Flask response serving the requested file, or 404 if not found.
        """
        # Flask's send_from_directory handles safe joins internally.
        safe_root = monitor.logs_dir
        target_path = (safe_root / filename).resolve()
        if safe_root.resolve() not in target_path.parents and safe_root.resolve() != target_path:
            abort(404)
        if not target_path.exists():
            abort(404)
        # Determine which directory to use based on the relative path.
        if "images/" in filename:
            return send_from_directory(str(monitor.images_dir), filename.split("images/")[-1])
        return send_from_directory(str(monitor.logs_dir), filename)

    return app


def _scheduler_loop() -> None:
    """Runs the global schedule loop in a dedicated thread.

    This function repeatedly calls ``schedule.run_pending()`` every second
    until the process exits.
    """
    logging.info("Scheduler thread started")
    while True:
        schedule.run_pending()
        time.sleep(1)


def start_scheduler_thread() -> threading.Thread:
    """Starts and returns the scheduler thread.

    Returns:
        The created scheduler thread object.
    """
    thread = threading.Thread(target=_scheduler_loop, daemon=True, name="scheduler")
    thread.start()
    return thread


def schedule_jobs(
    monitor: NetworkMonitor,
    latency_interval_min: int,
    bandwidth_interval_min: int,
    daily_report_time: str,
    weekly_report_weekday: str,
    weekly_report_time: str,
) -> None:
    """Configures recurring jobs for latency, bandwidth, and reports.

    Args:
        monitor: Monitor instance used to run tests and generate reports.
        latency_interval_min: Interval between latency tests, in minutes.
        bandwidth_interval_min: Interval between bandwidth tests, in minutes.
        daily_report_time: Local time (``HH:MM``) to generate daily reports.
        weekly_report_weekday: Name of the weekday (e.g. ``monday``) to
            generate the weekly report.
        weekly_report_time: Local time (``HH:MM``) to generate the weekly
            report.
    """
    schedule.every(latency_interval_min).minutes.do(monitor.run_latency_test)
    schedule.every(bandwidth_interval_min).minutes.do(monitor.run_bandwidth_test)

    # Daily report for the previous day.
    def daily_job() -> None:
        target = date.today() - timedelta(days=1)
        logging.info("Scheduled daily report for %s", target)
        monitor.generate_daily_report(target)

    schedule.every().day.at(daily_report_time).do(daily_job)

    # Weekly report for the preceding 7 days, ending with yesterday.
    weekday = weekly_report_weekday.strip().lower()
    valid_weekdays = {
        "monday": schedule.every().monday,
        "tuesday": schedule.every().tuesday,
        "wednesday": schedule.every().wednesday,
        "thursday": schedule.every().thursday,
        "friday": schedule.every().friday,
        "saturday": schedule.every().saturday,
        "sunday": schedule.every().sunday,
    }
    entry = valid_weekdays.get(weekday)
    if entry is None:
        logging.warning("Invalid weekly_report_weekday '%s', defaulting to Monday", weekly_report_weekday)
        entry = schedule.every().monday

    def weekly_job() -> None:
        end = date.today() - timedelta(days=1)
        logging.info("Scheduled weekly report ending on %s", end)
        monitor.generate_weekly_report(end)

    entry.at(weekly_report_time).do(weekly_job)


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parses command-line arguments for the network monitor.

    Args:
        argv: Optional list of argument strings. If omitted, defaults to
            ``sys.argv[1:]``.

    Returns:
        The populated ``argparse.Namespace`` with parsed values.
    """
    parser = argparse.ArgumentParser(
        description="Network connectivity and bandwidth monitor with web dashboard.",
    )
    parser.add_argument(
        "--db-path",
        default="network_monitor.db",
        help="Path to the SQLite database file (default: network_monitor.db).",
    )
    parser.add_argument(
        "--logs-dir",
        default="logs",
        help="Directory for daily/weekly HTML reports (default: logs).",
    )
    parser.add_argument(
        "--ping-target",
        default="8.8.8.8",
        help="Host to ping for latency checks (default: 8.8.8.8).",
    )
    parser.add_argument(
        "--latency-interval-min",
        type=int,
        default=10,
        help="Minutes between latency tests (default: 10).",
    )
    parser.add_argument(
        "--bandwidth-interval-min",
        type=int,
        default=30,
        help="Minutes between bandwidth tests (default: 30).",
    )
    parser.add_argument(
        "--daily-report-time",
        default="00:05",
        help="Local time HH:MM to generate the daily report for the previous day (default: 00:05).",
    )
    parser.add_argument(
        "--weekly-report-weekday",
        default="monday",
        help="Weekday (e.g. monday) to generate the weekly report (default: monday).",
    )
    parser.add_argument(
        "--weekly-report-time",
        default="00:10",
        help="Local time HH:MM to generate the weekly report for the preceding 7 days (default: 00:10).",
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="Host interface for the web dashboard (default: 0.0.0.0).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=5000,
        help="Port for the web dashboard (default: 5000).",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        help="Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL).",
    )

    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    """Entry point for the network monitor CLI.

    This function parses command-line arguments, initializes the monitor and
    database, schedules recurring jobs, starts the scheduler thread, and then
    runs the Flask development server to serve the dashboard.

    Args:
        argv: Optional list of argument strings. If omitted, defaults to
            ``sys.argv[1:]``.
    """
    args = parse_args(argv)

    log_level = getattr(logging, args.log_level.upper(), logging.INFO)
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    monitor = NetworkMonitor(
        db_path=args.db_path,
        logs_dir=args.logs_dir,
        ping_target=args.ping_target,
    )
    monitor.initialize_database()

    # Optionally run an initial test at startup so the dashboard isn't empty.
    logging.info("Running initial latency and bandwidth tests at startup")
    monitor.run_latency_test()
    monitor.run_bandwidth_test()

    schedule_jobs(
        monitor=monitor,
        latency_interval_min=args.latency_interval_min,
        bandwidth_interval_min=args.bandwidth_interval_min,
        daily_report_time=args.daily_report_time,
        weekly_report_weekday=args.weekly_report_weekday,
        weekly_report_time=args.weekly_report_time,
    )

    start_scheduler_thread()

    app = create_app(
        monitor=monitor,
        latency_interval_min=args.latency_interval_min,
        bandwidth_interval_min=args.bandwidth_interval_min,
    )

    logging.info("Starting web dashboard on %s:%s", args.host, args.port)
    app.run(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
