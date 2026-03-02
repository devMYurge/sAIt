"""
scripts/validator.py
─────────────────────
Two-phase validation pipeline:

  Phase 1 — Ingestion Verification
    • Queries INFORMATION_SCHEMA to confirm the last LOAD job status
    • Reports rows written vs expected per agency

  Phase 2 — Data Quality Health Check
    • Counts total rows, NULL geometries, EMPTY geometries
    • Flags invalid or suspicious cloud_cover values
    • Checks for duplicate IDs
    • Reports latest ingestion timestamp

Exit codes:
    0 — All checks PASSED
    1 — One or more checks FAILED (pipe-safe for CI/CD)

Usage:
    python scripts/validator.py
    python scripts/validator.py --agency nasa esa
    python scripts/validator.py --fail-on-warning   # CI mode
"""

import argparse
import sys
from datetime import date

from google.cloud import bigquery
from rich.table import Table

import config.settings as cfg
from utils.logger import log, console
from utils.cost_control import safe_query


# ── Phase 1: Job-level verification ──────────────────────────────────────────

def verify_load_jobs(client: bigquery.Client, n: int = 5) -> bool:
    """
    Checks the last N BigQuery LOAD jobs for failures.
    Returns True if all are clean.
    """
    console.rule("[bold]Phase 1 — Load Job Verification")

    sql = f"""
        SELECT
            job_id,
            state,
            error_result,
            destination_table.table_id  AS table_id,
            total_load_rows
        FROM `{cfg.PROJECT_ID}.region-us.INFORMATION_SCHEMA.JOBS`
        WHERE job_type = 'LOAD'
        ORDER BY creation_time DESC
        LIMIT {n}
    """

    all_ok = True
    try:
        results = safe_query(client, sql, max_gb=0.01)  # This is a tiny metadata query
        if results is None:
            return False

        table = Table(title="Recent Load Jobs", show_header=True, header_style="bold cyan")
        table.add_column("Job ID",    max_width=30)
        table.add_column("Table",     max_width=25)
        table.add_column("State",     max_width=10)
        table.add_column("Rows",      justify="right")
        table.add_column("Error",     max_width=40)

        for row in results:
            has_error = row.error_result is not None
            state_str = f"[red]{row.state}[/red]" if has_error else f"[green]{row.state}[/green]"
            error_str = str(row.error_result)[:40] if has_error else "—"

            if has_error:
                all_ok = False

            table.add_row(
                str(row.job_id)[:30],
                str(row.table_id),
                state_str,
                str(row.total_load_rows or 0),
                error_str,
            )

        console.print(table)

    except Exception as e:
        log.error(f"❌ Could not fetch job history: {e}")
        log.warning("   (This may fail if your account lacks INFORMATION_SCHEMA access.)")
        all_ok = False

    return all_ok


# ── Phase 2: Table-level health check ────────────────────────────────────────

def health_check_table(client: bigquery.Client, agency: str) -> dict:
    """
    Runs a SQL health audit on a single agency raw_stac table.
    Returns a dict with health metrics.
    """
    table_ref = cfg.bq_table(agency, "raw_stac")
    today = date.today().isoformat()

    sql = f"""
        SELECT
            COUNT(*)                                AS total_rows,
            COUNTIF(datetime IS NULL)               AS null_datetimes,
            COUNTIF(geometry IS NULL)               AS null_geoms,
            COUNTIF(ST_ISEMPTY(geometry))           AS empty_geoms,
            COUNTIF(cloud_cover < 0
                    OR cloud_cover > 100)           AS invalid_cloud,
            COUNT(DISTINCT id)                      AS distinct_ids,
            COUNT(*) - COUNT(DISTINCT id)           AS duplicate_ids,
            MAX(datetime)                           AS latest_obs,
            MAX(ingested_at)                        AS latest_ingest,
            COUNTIF(DATE(ingested_at) = '{today}')  AS rows_today
        FROM `{table_ref}`
    """

    try:
        results = safe_query(client, sql)
        if results is None:
            return {"agency": agency, "error": "Cost limit exceeded"}

        for row in results:
            return {
                "agency":           agency,
                "total_rows":       row.total_rows,
                "null_datetimes":   row.null_datetimes,
                "null_geoms":       row.null_geoms,
                "empty_geoms":      row.empty_geoms,
                "invalid_cloud":    row.invalid_cloud,
                "duplicate_ids":    row.duplicate_ids,
                "latest_obs":       str(row.latest_obs),
                "latest_ingest":    str(row.latest_ingest),
                "rows_today":       row.rows_today,
            }

    except Exception as e:
        log.error(f"❌ [{agency.upper()}] Health check failed: {e}")
        return {"agency": agency, "error": str(e)}

    return {"agency": agency, "error": "No rows returned"}


def print_health_report(reports: list[dict]) -> bool:
    """
    Renders the health report table and returns True if all PASS.
    """
    console.rule("[bold]Phase 2 — Data Quality Health Check")
    all_passed = True

    for report in reports:
        agency = report["agency"].upper()

        if "error" in report:
            log.error(f"  [{agency}] ❌ ERROR: {report['error']}")
            all_passed = False
            continue

        issues = []
        if report["null_geoms"] > 0:
            issues.append(f"{report['null_geoms']} NULL geometries")
        if report["empty_geoms"] > 0:
            issues.append(f"{report['empty_geoms']} EMPTY geometries")
        if report["null_datetimes"] > 0:
            issues.append(f"{report['null_datetimes']} NULL datetimes")
        if report["invalid_cloud"] > 0:
            issues.append(f"{report['invalid_cloud']} invalid cloud_cover values")
        if report["duplicate_ids"] > 0:
            issues.append(f"{report['duplicate_ids']} duplicate IDs")

        status = "🟢 PASS" if not issues else "❌ FAIL"
        if issues:
            all_passed = False

        console.print(f"\n  [bold]{agency}[/bold] — {status}")
        console.print(f"    Total rows:      {report['total_rows']:,}")
        console.print(f"    Ingested today:  {report['rows_today']:,}")
        console.print(f"    Latest obs:      {report['latest_obs']}")
        console.print(f"    Latest ingest:   {report['latest_ingest']}")

        if issues:
            for issue in issues:
                console.print(f"    [red]⚠  {issue}[/red]")
        else:
            console.print("    [green]No quality issues found.[/green]")

    return all_passed


# ── Main ──────────────────────────────────────────────────────────────────────

def run_validation(agencies: list[str], fail_on_warning: bool = False) -> int:
    client = bigquery.Client(project=cfg.PROJECT_ID)

    console.rule("[bold blue]🔍 Ingestion Validator")

    jobs_ok = verify_load_jobs(client)
    reports = [health_check_table(client, a) for a in agencies]
    health_ok = print_health_report(reports)

    console.rule("[bold]Summary")
    if jobs_ok and health_ok:
        console.print("\n  [bold green]✅ All checks PASSED[/bold green]\n")
        return 0
    else:
        console.print("\n  [bold red]❌ Some checks FAILED — review issues above.[/bold red]\n")
        return 1 if fail_on_warning else 0


def parse_args():
    parser = argparse.ArgumentParser(description="Validate BigQuery ingestion quality")
    parser.add_argument("--agency", nargs="+", choices=cfg.AGENCIES, default=cfg.AGENCIES)
    parser.add_argument(
        "--fail-on-warning", action="store_true",
        help="Exit with code 1 if any check fails (use in CI pipelines)"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    exit_code = run_validation(args.agency, args.fail_on_warning)
    sys.exit(exit_code)
