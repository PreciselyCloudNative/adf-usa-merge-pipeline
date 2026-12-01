"""Job entry points (python_wheel_task). Each prints a JSON result; failures raise so the task fails."""

import argparse
import json
import sys

from adf_merge import gold
from adf_merge.detect import run_detect, run_pending
from adf_merge.maintenance import after_releases
from adf_merge.release import DEFAULT_CHANGEFILE_TABLE, DEFAULT_SOURCE_TABLE, Params, to_json


def _spark():
    from pyspark.sql import SparkSession

    return SparkSession.builder.getOrCreate()


def _parser(description: str) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--bronze-schema", default="bronze")
    ap.add_argument("--ops-schema", default="ops")
    ap.add_argument("--silver-schema", default="silver")
    ap.add_argument("--gold-schema", default="gold")
    # Databricks also passes every job parameter to a wheel task as --<name>=<value>, with the underscores of the
    # job parameter names (source_table, changefile_table), so accept both spellings on both tasks.
    ap.add_argument("--source-table", "--source_table", dest="source_table", default=DEFAULT_SOURCE_TABLE)
    ap.add_argument("--changefile-table", "--changefile_table", dest="changefile_table", default=DEFAULT_CHANGEFILE_TABLE)
    return ap


def _params(a, **extra) -> Params:
    return Params(
        catalog=a.catalog, bronze_schema=a.bronze_schema, ops_schema=a.ops_schema, silver_schema=a.silver_schema,
        gold_schema=a.gold_schema, source_table=a.source_table, **extra
    )


def changefile_alerts(applied: list[dict]) -> list[str]:
    """One line per release whose changefile is waiting (deferred) or was not ready/consistent (MERGE fallback)."""
    lines = []
    for r in applied:
        if r.get("result") == "deferred":
            lines.append(f"{r['release']}: WAITING for the changefile ({r.get('reason')})")
        elif r.get("amended"):
            a = r["amended"]
            lines.append(f"{r['release']}: AMENDED, vendor re-marked it (pin {a['from_pin']} -> {a['to_pin']}); "
                         f"rollback {a['rollback'].get('rollback_method')}, now {r.get('result')}")
        if r.get("fallback_reason"):
            lines.append(f"{r['release']}: applied by MERGE, changefile not used ({r['fallback_reason']})")
    return lines


def detect_main(argv=None) -> None:
    a = _parser("Seed PROPOSED release labels from the vendor's release commits").parse_args(argv)
    print(to_json(run_detect(_spark(), _params(a))))


def release_main(argv=None) -> None:
    ap = _parser("Apply every pending adf_usa release in order")
    ap.add_argument("--use-changefile", default="true")
    ap.add_argument("--audit", default="true")
    ap.add_argument("--changefile-wait-days", type=int, default=3)
    ap.add_argument("--require-confirmed", default="false")
    ap.add_argument("--allow-large-change", default="false")
    ap.add_argument("--max-row-count-change-pct", type=float, default=1.0)
    ap.add_argument("--deleted-tolerance", type=int, default=50)
    a = ap.parse_args(argv)
    p = _params(
        a,
        allow_large_change=a.allow_large_change.lower() == "true",
        max_row_count_change_pct=a.max_row_count_change_pct,
        deleted_tolerance=a.deleted_tolerance,
        changefile_table=a.changefile_table,
        use_changefile=a.use_changefile.lower() == "true",
        audit=a.audit.lower() == "true",
        changefile_wait_days=a.changefile_wait_days,
    )
    spark = _spark()
    out = run_pending(spark, p, require_confirmed=a.require_confirmed.lower() == "true")
    out["maintenance"] = after_releases(spark, p, out["applied"])
    out["gold"] = gold.refresh(spark, p)
    print(to_json(out))
    # The release itself is fine (deferred, or applied by the MERGE fallback), but a human should know the changefile
    # was not usable. Exiting non-zero after the output is printed and maintenance has run makes the job's
    # on_failure email (alert_email) fire, so no extra mail infrastructure is needed.
    alerts = changefile_alerts(out["applied"])
    if alerts:
        sys.exit("CHANGEFILE ALERT:\n" + "\n".join(alerts))


if __name__ == "__main__":
    print(json.dumps({"error": "use the adf-detect / adf-release entry points"}))
