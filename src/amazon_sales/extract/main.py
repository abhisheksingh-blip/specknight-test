"""Wheel entry points for the extract and promote tasks of job ``amazon-sales-refresh``.

All three extract tasks share one staging folder (``_staging/<job_run_id>``); nothing is
visible to the pipeline until ``promote_landing`` runs after every extract succeeded.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from amazon_sales.extract import marketplaces
from amazon_sales.extract.catalog import catalog_unexpected_fields, enrich_asins
from amazon_sales.extract.landing import LandingWriter, unexpected_fields
from amazon_sales.extract.orders import compute_window, extract_order_lines, iso, order_unexpected_fields
from amazon_sales.extract.reports import (
    REPORT_TYPES,
    SETTLEMENT,
    apply_settlement_header,
    download_document,
    list_settlement_reports,
    parse_flat_file,
    request_and_download,
)
from amazon_sales.extract.run_log import PROMOTE_DATASET, RunLog, SparkRunLog, record_extract
from amazon_sales.extract.sp_api_client import REDACTOR, SpApiClient

logger = logging.getLogger("amazon_sales.extract")

ALL_DATASETS = ("order_lines", "returns_fba", "returns_mfn", "settlement", "listings", "catalog_items")
SETTLEMENT_LIST_DATASET = "settlement_list"
SETTLEMENT_LIST_MAX_DAYS = 89  # the Reports API only lists reports created in the last 90 days
_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _parse_date(value: str | None) -> datetime | None:
    if not value:
        return None
    ts = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def build_parser(description: str) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--catalog", required=True)
    p.add_argument("--raw-schema", default="raw")
    p.add_argument("--curated-schema", default="curated")
    p.add_argument("--job-run-id", required=True)
    p.add_argument("--seller-accounts", default="default", help="comma-separated secret-key prefixes")
    p.add_argument("--marketplace-ids", default="", help="comma-separated, e.g. ATVPDKIKX0DER")
    p.add_argument("--backfill-start-date", default="2024-01-01", help="used only when no watermark exists")
    p.add_argument("--window-start", default="", help="manual re-extract start (ISO date)")
    p.add_argument("--window-end", default="", help="manual re-extract end (ISO date)")
    p.add_argument("--overlap-hours", type=int, default=48)
    p.add_argument("--datasets", default=",".join(ALL_DATASETS))
    p.add_argument("--landing-root", default="", help="defaults to /Volumes/<catalog>/<raw_schema>/landing")
    p.add_argument("--max-asins", type=int, default=1000, help="catalog lookups per marketplace and run")
    return p


@dataclass
class Settings:
    catalog: str
    raw_schema: str
    curated_schema: str
    job_run_id: str
    seller_accounts: list[str]
    marketplace_ids: list[str]
    backfill_start: datetime
    window_start: datetime | None
    window_end: datetime | None
    overlap_hours: int
    datasets: list[str]
    landing_root: str
    max_asins: int

    def table(self, schema: str, name: str) -> str:
        return f"{self.catalog}.{schema}.{name}"


def parse_settings(argv: list[str] | None, description: str = "Amazon SP-API extract") -> Settings:
    a = build_parser(description).parse_args(argv)
    accounts = marketplaces.parse_ids(a.seller_accounts)
    mids = marketplaces.parse_ids(a.marketplace_ids)
    datasets = marketplaces.parse_ids(a.datasets)
    for name in [a.catalog, a.raw_schema, a.curated_schema, a.job_run_id, *accounts]:
        if not _NAME_RE.match(name):
            raise SystemExit(f"Invalid name {name!r}: only letters, digits, '_' and '-' are allowed")
    for mid in mids:
        marketplaces.get(mid)
    unknown = set(datasets) - set(ALL_DATASETS)
    if unknown:
        raise SystemExit(f"Unknown datasets {sorted(unknown)}; expected a subset of {ALL_DATASETS}")
    return Settings(
        catalog=a.catalog,
        raw_schema=a.raw_schema,
        curated_schema=a.curated_schema,
        job_run_id=a.job_run_id,
        seller_accounts=accounts,
        marketplace_ids=mids,
        backfill_start=_parse_date(a.backfill_start_date),
        window_start=_parse_date(a.window_start),
        window_end=_parse_date(a.window_end),
        overlap_hours=a.overlap_hours,
        datasets=datasets,
        landing_root=a.landing_root or f"/Volumes/{a.catalog}/{a.raw_schema}/landing",
        max_asins=a.max_asins,
    )


@dataclass
class Context:
    settings: Settings
    run_log: RunLog
    writer: LandingWriter
    client_for: Callable[[str, str], Any]
    now: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


def _client_factory() -> Callable[[str, str], Any]:
    cache: dict[tuple[str, str], SpApiClient] = {}

    def client_for(account: str, marketplace_id: str) -> SpApiClient:
        key = (account, marketplaces.endpoint_for(marketplace_id))
        if key not in cache:
            cache[key] = SpApiClient(account, key[1])
        return cache[key]

    return client_for


def _extract(ctx: Context, dataset: str, account: str, mid: str | None, extract_run_id: str, fn: Callable[[], dict]):
    """Run one extract unit and log it to extract_runs; failures are logged then re-raised."""
    started = datetime.now(timezone.utc)
    base = dict(
        extract_run_id=extract_run_id,
        job_run_id=ctx.settings.job_run_id,
        dataset=dataset,
        seller_account=account,
        marketplace_id=mid,
        started_at=started,
    )
    try:
        result = fn()
    except Exception as exc:
        record_extract(ctx.run_log, **base, status="FAILED", error_message=REDACTOR.redact(f"{type(exc).__name__}: {exc}"))
        logger.error("Extract %s failed", extract_run_id)
        raise
    record_extract(ctx.run_log, **base, **result)
    logger.info("Extract %s: %s, %s records", extract_run_id, result["status"], result.get("record_count"))


def _write(ctx: Context, dataset: str, extract_run_id: str, account: str, mid: str | None, original: bytes,
           original_ext: str, rows: list[dict], start: datetime | None, end: datetime | None,
           report_type: str, report_id: str | None, source_fields: list[str] | None = None) -> dict:
    """Write both files. ``source_fields`` is API drift found by the caller; report drift is
    found here from the raw rows (projected API records never show unknown fields)."""
    drift = sorted(set(source_fields or ()) | set(unexpected_fields(dataset, rows)))
    if drift:
        logger.warning("Extract %s: source fields not on the allowlist (schema drift): %s",
                       extract_run_id, ", ".join(drift))
    original_path = ctx.writer.write_original(dataset, f"{extract_run_id}.{original_ext}", original)
    lineage = {
        "_extract_run_id": extract_run_id,
        "_report_id": report_id,
        "_report_type": report_type,
        "_seller_account": account,
        "_marketplace_id": mid,
        "_data_start": iso(start) if start else None,
        "_data_end": iso(end) if end else None,
        "_original_file": original_path,
    }
    normalized_path, count = ctx.writer.write_normalized(dataset, f"{extract_run_id}.jsonl", rows, lineage)
    return dict(
        status="SUCCEEDED",
        record_count=count,
        report_type=report_type,
        report_id=report_id,
        data_start_time=start,
        data_end_time=end,
        original_file_path=original_path,
        normalized_file_path=normalized_path,
        unexpected_fields=", ".join(drift) or None,
    )


def _pairs(s: Settings):
    if not s.marketplace_ids:
        raise SystemExit("--marketplace-ids is required")
    for account in s.seller_accounts:
        for mid in s.marketplace_ids:
            yield account, mid


def run_orders(ctx: Context) -> None:
    s = ctx.settings
    if "order_lines" not in s.datasets:
        return
    for account, mid in _pairs(s):
        client = ctx.client_for(account, mid)
        wm = ctx.run_log.watermark("order_lines", account, mid)
        windows = compute_window(wm, s.overlap_hours, ctx.now, s.backfill_start, s.window_start, s.window_end)
        for i, window in enumerate(windows):
            erid = f"{s.job_run_id}-order_lines-{account}-{mid}-{i}"

            def unit(window=window, erid=erid, client=client, account=account, mid=mid):
                extract = extract_order_lines(client, [mid], window)
                raw = json.dumps(extract.raw_pages, sort_keys=True).encode()
                return _write(ctx, "order_lines", erid, account, mid, raw, "json", extract.records,
                              window.start, window.end, "ORDERS_API", None,
                              order_unexpected_fields(extract.raw_pages))

            _extract(ctx, "order_lines", account, mid, erid, unit)


def run_reports(ctx: Context) -> None:
    s = ctx.settings
    for account, mid in _pairs(s):
        client = ctx.client_for(account, mid)
        for dataset in ("returns_fba", "returns_mfn", "listings"):
            if dataset not in s.datasets:
                continue
            report_type = REPORT_TYPES[dataset]
            if dataset == "listings":
                windows = [(None, ctx.now)]  # full snapshot every run
            else:
                wm = ctx.run_log.watermark(dataset, account, mid)
                windows = [(w.start, w.end) for w in compute_window(
                    wm, s.overlap_hours, ctx.now, s.backfill_start, s.window_start, s.window_end)]
            for i, (start, end) in enumerate(windows):
                erid = f"{s.job_run_id}-{dataset}-{account}-{mid}-{i}"

                def unit(dataset=dataset, report_type=report_type, start=start, end=end, erid=erid,
                         client=client, account=account, mid=mid):
                    result = request_and_download(client, report_type, [mid], start, end)
                    if result.status == "NO_DATA":
                        return dict(status="NO_DATA", record_count=0, report_type=report_type,
                                    report_id=result.report_id, data_start_time=start, data_end_time=end)
                    rows = parse_flat_file(result.raw_bytes)
                    return _write(ctx, dataset, erid, account, mid, result.raw_bytes, "tsv", rows, start, end,
                                  report_type, result.report_id)

                _extract(ctx, dataset, account, mid, erid, unit)
        if "settlement" in s.datasets:
            _run_settlement(ctx, client, account, mid)


def _run_settlement(ctx: Context, client: Any, account: str, mid: str) -> None:
    s = ctx.settings
    # The listing is logged as its own dataset: its data_end_time is the settlement watermark,
    # and its record_count (reports found) is kept out of the settlement line counts.
    wm = ctx.run_log.watermark(SETTLEMENT_LIST_DATASET, account, mid)
    since = (wm - timedelta(hours=s.overlap_hours)) if wm else s.backfill_start
    since = max(since, ctx.now - timedelta(days=SETTLEMENT_LIST_MAX_DAYS))
    list_id = f"{s.job_run_id}-settlement-{account}-{mid}-list"
    reports: list[dict] = []

    def listing():
        reports.extend(r for r in list_settlement_reports(client, since)
                       if not r.get("marketplaceIds") or mid in r["marketplaceIds"])
        return dict(status="SUCCEEDED" if reports else "NO_DATA", record_count=len(reports),
                    report_type=SETTLEMENT, data_start_time=since, data_end_time=ctx.now)

    _extract(ctx, SETTLEMENT_LIST_DATASET, account, mid, list_id, listing)
    for report in sorted(reports, key=lambda r: r["reportId"]):
        erid = f"{s.job_run_id}-settlement-{account}-{mid}-{report['reportId']}"

        def unit(report=report, erid=erid):
            data = download_document(client, report["reportDocumentId"])
            rows = apply_settlement_header(parse_flat_file(data))
            return _write(ctx, "settlement", erid, account, mid, data, "tsv", rows,
                          _parse_date(report.get("dataStartTime")), _parse_date(report.get("dataEndTime")),
                          SETTLEMENT, report["reportId"])

        _extract(ctx, "settlement", account, mid, erid, unit)


def catalog_candidates_from_spark(spark: Any, s: Settings) -> dict[str, list[str]]:
    """ASINs per marketplace seen in curated tables and not enriched in the last 7 days."""
    sources = [
        s.table(s.curated_schema, "products"),
        s.table(s.curated_schema, "order_items"),
    ]
    existing = [t for t in sources if spark.catalog.tableExists(t)]
    if not existing:
        logger.info("No curated tables yet; catalog enrichment starts on the next run")
        return {}
    seen = " UNION ".join(f"SELECT asin, marketplace_id FROM {t} WHERE asin IS NOT NULL" for t in existing)
    recent_table = s.table(s.raw_schema, "bronze_catalog_items")
    recent = ""
    if spark.catalog.tableExists(recent_table):
        recent = (f"LEFT ANTI JOIN (SELECT asin, marketplace_id FROM {recent_table} "
                  f"WHERE _ingested_at >= current_timestamp() - INTERVAL 7 DAYS) r USING (asin, marketplace_id)")
    rows = spark.sql(f"SELECT DISTINCT s.asin, s.marketplace_id FROM ({seen}) s {recent}").collect()
    out: dict[str, list[str]] = {}
    for row in rows:
        out.setdefault(row["marketplace_id"], []).append(row["asin"])
    return {mid: sorted(asins)[: s.max_asins] for mid, asins in out.items()}


def run_catalog(ctx: Context, candidates: dict[str, list[str]]) -> None:
    s = ctx.settings
    if "catalog_items" not in s.datasets:
        return
    for account, mid in _pairs(s):
        client = ctx.client_for(account, mid)
        asins = candidates.get(mid, [])
        erid = f"{s.job_run_id}-catalog_items-{account}-{mid}-0"

        def unit(client=client, asins=asins, erid=erid, account=account, mid=mid):
            if not asins:
                return dict(status="NO_DATA", record_count=0, report_type="CATALOG_ITEMS_API",
                            data_end_time=ctx.now)
            records, raw = enrich_asins(client, asins, mid)
            return _write(ctx, "catalog_items", erid, account, mid, json.dumps(raw, sort_keys=True).encode(),
                          "json", records, None, ctx.now, "CATALOG_ITEMS_API", None, catalog_unexpected_fields(raw))

        _extract(ctx, "catalog_items", account, mid, erid, unit)


def run_promote(ctx: Context) -> list[str]:
    promoted = ctx.writer.promote()
    record_extract(
        ctx.run_log,
        extract_run_id=f"{ctx.settings.job_run_id}-promote",
        job_run_id=ctx.settings.job_run_id,
        dataset=PROMOTE_DATASET,
        seller_account="*",
        status="SUCCEEDED",
        record_count=len(promoted),
        data_end_time=ctx.now,
    )
    return promoted


# -- entry points ------------------------------------------------------------------


def _spark():
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _context(argv: list[str] | None, description: str) -> tuple[Context, Any]:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    s = parse_settings(argv, description)
    spark = _spark()
    run_log = SparkRunLog(spark, s.table(s.raw_schema, "extract_runs"))
    ctx = Context(s, run_log, LandingWriter(s.landing_root, s.job_run_id), _client_factory())
    logger.info("Job run %s: accounts=%s marketplaces=%s datasets=%s",
                s.job_run_id, s.seller_accounts, s.marketplace_ids, s.datasets)
    return ctx, spark


def extract_orders(argv: list[str] | None = None) -> None:
    ctx, _ = _context(argv, "Extract Amazon orders and order items")
    run_orders(ctx)


def extract_reports(argv: list[str] | None = None) -> None:
    ctx, _ = _context(argv, "Extract Amazon returns, listings and settlement reports")
    run_reports(ctx)


def extract_catalog(argv: list[str] | None = None) -> None:
    ctx, spark = _context(argv, "Enrich ASINs with Catalog Items brand and category")
    run_catalog(ctx, catalog_candidates_from_spark(spark, ctx.settings))


def promote_landing(argv: list[str] | None = None) -> None:
    ctx, _ = _context(argv, "Promote this run's staged landing files")
    run_promote(ctx)
