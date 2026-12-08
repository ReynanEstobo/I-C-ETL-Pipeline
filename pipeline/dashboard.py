"""Serve a read-only local dashboard over the published daily summaries.

Run with ``python -m pipeline.dashboard``. The server binds to loopback only
and reads the same SOURCE_DATABASE_URL used by the ETL pipeline.
"""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from uuid import UUID

import psycopg

from pipeline.connection import SourceConnectionError, connect_source

ROOT = Path(__file__).resolve().parents[1]
HTML_PATH = ROOT / "dashboard" / "index.html"
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")


def _date_param(params: dict[str, list[str]], name: str) -> date | None:
    raw = (params.get(name) or [""])[0]
    if not raw:
        return None
    if not DATE_RE.fullmatch(raw):
        raise ValueError(f"{name} must use YYYY-MM-DD format")
    try:
        return date.fromisoformat(raw)
    except ValueError:
        raise ValueError(f"{name} must be a real calendar date") from None


def dashboard_data(query: str) -> dict:
    """Return filtered dashboard aggregates and publication freshness metadata."""
    params = parse_qs(query, keep_blank_values=True)
    start = _date_param(params, "start")
    end = _date_param(params, "end")
    if start and end and start > end:
        raise ValueError("Start date must be on or before end date")

    branch = (params.get("branch") or [""])[0]
    if branch:
        try:
            branch = str(UUID(branch))
        except ValueError:
            raise ValueError("Choose a valid branch") from None

    with connect_source() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """SELECT min(report_date), max(report_date), max(reporting_cutoff),
                          max(refreshed_at)
                   FROM analytics.daily_branch_summary"""
            )
            earliest_date, latest_date, cutoff, refreshed_at = cursor.fetchone()
            if latest_date is None:
                return {
                    "empty": True, "branches": [], "series": [], "branch_totals": [],
                    "totals": {}, "meta": {"reporting_cutoff": None,
                    "refreshed_at": None, "latest_date": None},
                }

            end = end or latest_date
            start = start or max(earliest_date, end - timedelta(days=29))
            cursor.execute(
                """SELECT DISTINCT b.id::text, b.branch_name
                   FROM analytics.daily_branch_summary s
                   JOIN public.branches b ON b.id = s.branch_id
                   ORDER BY b.branch_name"""
            )
            branches = [{"id": row[0], "name": row[1]} for row in cursor.fetchall()]

            cursor.execute(
                """SELECT count(DISTINCT s.report_date), count(DISTINCT s.branch_id),
                          coalesce(sum(s.order_count), 0),
                          coalesce(sum(s.released_order_count), 0),
                          coalesce(avg(s.unique_customer_count) FILTER (WHERE s.order_count > 0), 0),
                          coalesce(sum(s.total_weight_kg), 0),
                          coalesce(sum(s.order_value_php), 0),
                          coalesce(sum(s.payment_count), 0),
                          coalesce(sum(s.cash_received_php), 0),
                          coalesce(sum(s.expense_total_php), 0)
                   FROM analytics.daily_branch_summary s
                   WHERE s.report_date BETWEEN %s AND %s
                     AND (%s::uuid IS NULL OR s.branch_id = %s::uuid)""",
                (start, end, branch or None, branch or None),
            )
            row = cursor.fetchone()
            totals = {
                "days_with_activity": row[0], "branches_with_activity": row[1],
                "orders": int(row[2]), "released_orders": int(row[3]),
                "release_rate_pct": float(100 * row[3] / row[2]) if row[2] else 0,
                "avg_daily_customers": float(row[4]), "weight_kg": float(row[5]),
                "order_value_php": float(row[6]), "payments": int(row[7]),
                "cash_received_php": float(row[8]), "expenses_php": float(row[9]),
                "net_cash_php": float(row[8] - row[9]),
            }

            cursor.execute(
                """SELECT s.report_date,
                          sum(s.order_value_php), sum(s.cash_received_php),
                          sum(s.expense_total_php), sum(s.order_count),
                          sum(s.released_order_count), sum(s.unique_customer_count)
                   FROM analytics.daily_branch_summary s
                   WHERE s.report_date BETWEEN %s AND %s
                     AND (%s::uuid IS NULL OR s.branch_id = %s::uuid)
                   GROUP BY s.report_date ORDER BY s.report_date""",
                (start, end, branch or None, branch or None),
            )
            series = [{
                "date": item[0].isoformat(), "sales": float(item[1]),
                "collections": float(item[2]), "expenses": float(item[3]),
                "orders": int(item[4]), "released_orders": int(item[5]),
                "customer_activity": int(item[6]),
            } for item in cursor.fetchall()]

            cursor.execute(
                """SELECT b.id::text, b.branch_name, count(DISTINCT s.report_date),
                          sum(s.order_count), sum(s.released_order_count),
                          avg(s.unique_customer_count) FILTER (WHERE s.order_count > 0),
                          sum(s.total_weight_kg), sum(s.order_value_php),
                          sum(s.cash_received_php), sum(s.expense_total_php),
                          sum(s.payment_count)
                   FROM analytics.daily_branch_summary s
                   JOIN public.branches b ON b.id = s.branch_id
                   WHERE s.report_date BETWEEN %s AND %s
                     AND (%s::uuid IS NULL OR s.branch_id = %s::uuid)
                   GROUP BY b.id, b.branch_name ORDER BY sum(s.order_value_php) DESC,
                          b.branch_name""",
                (start, end, branch or None, branch or None),
            )
            branch_totals = [{
                "id": item[0], "name": item[1], "active_days": item[2],
                "orders": int(item[3]), "released_orders": int(item[4]),
                "release_rate_pct": float(100 * item[4] / item[3]) if item[3] else 0,
                "avg_daily_customers": float(item[5] or 0),
                "weight_kg": float(item[6]), "sales_php": float(item[7]),
                "cash_php": float(item[8]), "expenses_php": float(item[9]),
                "payments": int(item[10]),
            } for item in cursor.fetchall()]

    return {
        "empty": False,
        "branches": branches,
        "series": series,
        "branch_totals": branch_totals,
        "totals": totals,
        "meta": {
            "reporting_cutoff": cutoff.isoformat() if cutoff else None,
            "refreshed_at": refreshed_at.isoformat() if refreshed_at else None,
            "earliest_date": earliest_date.isoformat(),
            "latest_date": latest_date.isoformat(),
            "start": start.isoformat(), "end": end.isoformat(),
        },
    }


class DashboardHandler(BaseHTTPRequestHandler):
    """Serve the dashboard page and a small JSON aggregate endpoint."""

    server_version = "ICLaundryDashboard/1.0"

    def do_GET(self):  # noqa: N802 - required by BaseHTTPRequestHandler
        request = urlparse(self.path)
        if request.path == "/":
            try:
                html = HTML_PATH.read_bytes()
            except OSError:
                self.send_error(500, "Dashboard page is unavailable")
                return
            self._respond(200, html, "text/html; charset=utf-8")
        elif request.path == "/api/dashboard":
            try:
                payload = json.dumps(dashboard_data(request.query), allow_nan=False).encode()
            except ValueError as error:
                self._respond(400, json.dumps({"error": str(error)}).encode(),
                              "application/json; charset=utf-8")
                return
            except (SourceConnectionError, psycopg.Error):
                payload = json.dumps({
                    "error": "Could not fetch dashboard data directly from PostgreSQL. Check SOURCE_DATABASE_URL, network access, and SELECT access to analytics.daily_branch_summary and public.branches.",
                }).encode()
                self._respond(503, payload, "application/json; charset=utf-8")
                return
            except Exception as error:
                # Keep the HTTP response usable while avoiding query or credential details.
                print(f"Dashboard API error: {type(error).__name__}", flush=True)
                payload = json.dumps({
                    "error": "The dashboard API hit an unexpected error while reading PostgreSQL. Restart the dashboard and refresh the page.",
                }).encode()
                self._respond(500, payload, "application/json; charset=utf-8")
                return
            self._respond(200, payload, "application/json; charset=utf-8")
        else:
            self.send_error(404)

    def _respond(self, status: int, body: bytes, content_type: str):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format, *_args):
        # Keep local logs clear of query parameters or data.
        return


class DashboardServer(ThreadingHTTPServer):
    # Avoid multiple stale copies of the dashboard sharing this local port.
    allow_reuse_address = False


def main() -> int:
    host, port = "127.0.0.1", 8765
    server = DashboardServer((host, port), DashboardHandler)
    print(f"I&C Laundry dashboard: http://{host}:{port}")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nDashboard stopped.")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
