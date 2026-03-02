"""
utils/cost_control.py
──────────────────────
Dry-run cost estimator for BigQuery queries.
Blocks any query that would scan more than MAX_QUERY_GB.

Usage:
    from utils.cost_control import safe_query

    results = safe_query(client, sql)
"""

from google.cloud import bigquery
from utils.logger import log
import config.settings as cfg


def estimate_query_gb(client: bigquery.Client, sql: str) -> float:
    """Returns the estimated GB a query would scan (free dry-run)."""
    job_config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
    dry_job = client.query(sql, job_config=job_config)
    return dry_job.total_bytes_processed / (1024 ** 3)


def safe_query(
    client: bigquery.Client,
    sql: str,
    max_gb: float | None = None,
) -> bigquery.table.RowIterator | None:
    """
    Estimates cost, then executes only if within the allowed GB limit.

    Args:
        client:  BigQuery client instance.
        sql:     The SQL query to run.
        max_gb:  Override the default MAX_QUERY_GB from settings.

    Returns:
        RowIterator on success, None if blocked.
    """
    limit = max_gb if max_gb is not None else cfg.MAX_QUERY_GB
    gb = estimate_query_gb(client, sql)

    log.info(f"💰 Estimated scan: [bold]{gb:.4f} GB[/bold] (limit: {limit} GB)")

    if gb > limit:
        log.error(
            f"❌ BLOCKED — query would scan {gb:.4f} GB, "
            f"exceeding your safety limit of {limit} GB."
        )
        return None

    log.info("✅ Within budget. Executing query...")
    return client.query(sql).result()
