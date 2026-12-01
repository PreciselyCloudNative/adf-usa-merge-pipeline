"""Apply one Precisely release of adf_usa to adf_usa_current (hash-diff MERGE).

Flow (idempotent per release_version):
    plan      -> look up the release_label pin, assign the next release_seq, refuse if already COMPLETE
    gate      -> read the source pinned to that Delta version, check schema / keys / coordinates / row count
    dry run   -> optionally stop here with a full diff preview (no writes)
    apply     -> one atomic MERGE into adf_usa_current (state APPLIED, rollback pointer recorded)
    publish   -> append the slim change log, and archive the versions this release superseded (adf_usa_history)
    validate  -> counts vs expectations, row count and content fingerprint vs the pinned source (state COMPLETE)

Rollback: RESTORE adf_usa_current to the version recorded as `current_table_version` of the PREVIOUS release.
"""

import json
import uuid
from dataclasses import dataclass, field

from adf_merge.hashing import HASH_SPEC_VERSION, row_hash_expr
from adf_merge.schema import HASH_COLUMNS, KEY_COLUMN, SOURCE_COLUMNS

DEFAULT_SOURCE_TABLE = "precisely_product_share.precisely_db_property_graph.adf_usa"
DEFAULT_CHANGEFILE_TABLE = "precisely_product_share.precisely_db_property_graph.adf_usa_changefile"
ATTR_COLUMNS = [c for c in SOURCE_COLUMNS if c != KEY_COLUMN]
EXPECTED_TYPES = {KEY_COLUMN: "string", **{n: t for n, t in HASH_COLUMNS}}


class GateError(RuntimeError):
    """A safety gate failed; nothing was applied."""


@dataclass
class Params:
    catalog: str
    release_version: str = ""
    bronze_schema: str = "bronze"
    ops_schema: str = "ops"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    dry_run: bool = False
    source_table: str = DEFAULT_SOURCE_TABLE
    expect_added: int | None = None
    expect_updated: int | None = None
    expect_deleted: int | None = None
    deleted_tolerance: int = 50
    max_row_count_change_pct: float = 1.0
    allow_large_change: bool = False
    changefile_table: str = DEFAULT_CHANGEFILE_TABLE
    use_changefile: bool = True
    audit: bool = True
    changefile_wait_days: int = 3
    method: str = "MERGE"
    fallback_reason: str | None = None
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])

    @property
    def current(self):
        return f"{self.catalog}.{self.bronze_schema}.adf_usa_current"

    @property
    def change_log(self):
        return f"{self.catalog}.{self.bronze_schema}.adf_usa_change_log"

    @property
    def history(self):
        return f"{self.catalog}.{self.bronze_schema}.adf_usa_history"

    @property
    def release_label(self):
        return f"{self.catalog}.{self.ops_schema}.release_label"

    @property
    def release_log(self):
        return f"{self.catalog}.{self.ops_schema}.release_log"


# ---------------------------------------------------------------------------------------------
# Pure helpers (unit-tested without Spark)
# ---------------------------------------------------------------------------------------------


TIME_TRAVEL_EXPIRED = "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"
BASELINE_STATUS = "BASELINE"
FIRST_RELEASE_SEQ = 1


def check_counts(actual: dict, expected: dict, deleted_tolerance: int) -> list[str]:
    """Compare ADDED/UPDATED exactly and DELETED within tolerance. Returns a list of problems."""
    problems = []
    for key in ("added", "updated"):
        exp = expected.get(key)
        if exp is not None and actual[key] != exp:
            problems.append(f"{key}: got {actual[key]}, expected {exp}")
    exp = expected.get("deleted")
    if exp is not None and abs(actual["deleted"] - exp) > deleted_tolerance:
        problems.append(f"deleted: got {actual['deleted']}, expected {exp} +/- {deleted_tolerance}")
    return problems


def row_count_change_pct(source_rows: int, current_live_rows: int) -> float:
    if current_live_rows == 0:
        return 100.0
    return abs(source_rows - current_live_rows) * 100.0 / current_live_rows


def merge_parts(p: Params, release_seq: int) -> dict:
    """SQL fragments shared by the hash-diff MERGE and the changefile MERGE."""
    stamp = (
        f"release_version = '{p.release_version}', release_seq = {release_seq}, "
        f"changed_at = current_timestamp(), hash_spec_version = {HASH_SPEC_VERSION}"
    )
    insert_cols = ", ".join(
        SOURCE_COLUMNS
        + ["row_hash", "hash_spec_version", "status", "release_version", "release_seq", "changed_at", "reappeared"]
    )
    # The first release is the baseline: its rows are BASELINE, not ADDED (bootstrap_load_current.py does the same).
    insert_status = BASELINE_STATUS if release_seq == FIRST_RELEASE_SEQ else "ADDED"
    insert_vals = ", ".join(
        [f"s.{c}" for c in SOURCE_COLUMNS]
        + ["s.row_hash", str(HASH_SPEC_VERSION), f"'{insert_status}'", f"'{p.release_version}'", str(release_seq),
           "current_timestamp()", "false"]
    )
    return {
        "stamp": stamp,
        "set_attrs": ", ".join(f"{c} = s.{c}" for c in ATTR_COLUMNS),
        "null_attrs": ", ".join(f"{c} = NULL" for c in ATTR_COLUMNS),
        "insert_cols": insert_cols,
        "insert_vals": insert_vals,
    }


def merge_sql(p: Params, release_seq: int, view: str = "adf_src_h") -> str:
    """The single atomic MERGE. Unchanged rows match no clause, so they are never rewritten.

    Target columns in SET are unqualified (standard Delta MERGE syntax), source values use alias s.
    """
    m = merge_parts(p, release_seq)
    return f"""
MERGE INTO {p.current} t
USING {view} s
ON t.{KEY_COLUMN} = s.{KEY_COLUMN}
WHEN MATCHED AND t.status = 'DELETED' THEN UPDATE SET
  {m['set_attrs']}, row_hash = s.row_hash, status = 'ADDED', reappeared = true, {m['stamp']}
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
  {m['set_attrs']}, row_hash = s.row_hash, status = 'UPDATED', reappeared = false, {m['stamp']}
WHEN NOT MATCHED THEN INSERT ({m['insert_cols']}) VALUES ({m['insert_vals']})
WHEN NOT MATCHED BY SOURCE AND t.status <> 'DELETED' THEN UPDATE SET
  {m['null_attrs']}, row_hash = NULL, status = 'DELETED', reappeared = false, {m['stamp']}
"""


# ---------------------------------------------------------------------------------------------
# Spark steps
# ---------------------------------------------------------------------------------------------


def _log_update(spark, p: Params, **fields):
    sets = []
    for k, v in fields.items():
        if v is None:
            sets.append(f"{k} = NULL")
        elif isinstance(v, str):
            sets.append(f"{k} = '{v.replace(chr(39), chr(39) * 2)}'")
        elif k.endswith("_at"):
            sets.append(f"{k} = current_timestamp()")
        else:
            sets.append(f"{k} = {v}")
    spark.sql(f"UPDATE {p.release_log} SET {', '.join(sets)} WHERE release_version = '{p.release_version}'")


def plan_release(spark, p: Params) -> dict:
    label = spark.sql(
        f"SELECT * FROM {p.release_label} WHERE release_version = '{p.release_version}'"
    ).collect()
    if not label:
        raise GateError(f"release {p.release_version} not found in {p.release_label}")
    label = label[0].asDict()
    if label["source_delta_version"] is None:
        raise GateError(f"release {p.release_version} has no source_delta_version pin")

    log = {r["release_version"]: r.asDict() for r in spark.table(p.release_log).collect()}
    mine = log.get(p.release_version)
    if mine and mine["state"] == "COMPLETE":
        return {"noop": True, "reason": "already COMPLETE", "label": label}

    done_seqs = [r["release_seq"] for r in log.values() if r["state"] == "COMPLETE"]
    last_seq = max(done_seqs) if done_seqs else 0
    seq = mine["release_seq"] if mine else last_seq + 1
    if seq != last_seq + 1:
        raise GateError(f"release_seq {seq} is not next after last COMPLETE {last_seq}; apply releases in order")
    return {"noop": False, "label": label, "release_seq": seq, "existing_log": mine}


def read_source(spark, p: Params, pin: int):
    return spark.sql(f"SELECT * FROM {p.source_table} VERSION AS OF {pin}")


def gate_source(spark, p: Params, src, label: dict) -> dict:
    from pyspark.sql import functions as F

    types = {f.name: f.dataType.simpleString() for f in src.schema}
    if types != EXPECTED_TYPES:
        missing = sorted(set(EXPECTED_TYPES) - set(types))
        extra = sorted(set(types) - set(EXPECTED_TYPES))
        changed = sorted(c for c in set(types) & set(EXPECTED_TYPES) if types[c] != EXPECTED_TYPES[c])
        raise GateError(f"source schema drift: missing={missing} extra={extra} type_changed={changed}")

    s = src.agg(
        F.count("*").alias("n"),
        F.countDistinct(KEY_COLUMN).alias("distinct_keys"),
        F.sum(F.col(KEY_COLUMN).isNull().cast("int")).alias("null_keys"),
        F.sum(
            (
                F.isnan("LATITUDE")
                | F.isnan("LONGITUDE")
                | F.col("LATITUDE").isin(float("inf"), float("-inf"))
                | F.col("LONGITUDE").isin(float("inf"), float("-inf"))
            ).cast("int")
        ).alias("nonfinite"),
    ).collect()[0].asDict()
    if s["null_keys"] or s["distinct_keys"] != s["n"]:
        raise GateError(f"source keys not unique/non-null: {s}")
    if s["nonfinite"]:
        raise GateError(f"{s['nonfinite']} source rows have non-finite coordinates")

    if label.get("vendor_row_count") is not None and s["n"] != label["vendor_row_count"]:
        raise GateError(f"source rows {s['n']} != vendor_row_count {label['vendor_row_count']}")

    cur = spark.table(p.current)
    live = cur.filter("status <> 'DELETED'").count()
    pct = row_count_change_pct(s["n"], live)
    if cur.limit(1).count():  # an empty table (baseline being reloaded after a rollback) has nothing to compare to
        specs = [r[0] for r in cur.filter("status <> 'DELETED'").select("hash_spec_version").distinct().collect()]
        if specs != [HASH_SPEC_VERSION]:
            raise GateError(f"current hash_spec_version {specs} != code {HASH_SPEC_VERSION}; migrate first")
        if pct > p.max_row_count_change_pct and not p.allow_large_change:
            raise GateError(f"row count moves {pct:.2f}% (> {p.max_row_count_change_pct}%): source {s['n']} vs live {live}")
    return {"source_rows": s["n"], "current_live_rows": live, "row_count_change_pct": round(pct, 4)}


def hashed_source(src):
    return src.select(*SOURCE_COLUMNS, row_hash_expr().alias("row_hash"))


def diff_preview(spark, p: Params, src_h) -> dict:
    """Read-only classification of what the MERGE would do."""
    from pyspark.sql import functions as F

    cur = spark.table(p.current).select(
        F.col(KEY_COLUMN).alias("ckey"), F.col("row_hash").alias("chash"), F.col("status").alias("cstatus")
    )
    s = src_h.select(F.col(KEY_COLUMN).alias("skey"), F.col("row_hash").alias("shash"))
    j = s.join(cur, F.col("skey") == F.col("ckey"), "full_outer")
    kind = (
        F.when(F.col("ckey").isNull(), "added")
        .when(F.col("skey").isNull() & (F.col("cstatus") != "DELETED"), "deleted")
        .when(F.col("skey").isNull(), "already_deleted")
        .when(F.col("cstatus") == "DELETED", "reappeared")
        .when(F.col("shash") != F.col("chash"), "updated")
        .otherwise("unchanged")
    )
    out = {r["kind"]: r["n"] for r in j.select(kind.alias("kind")).groupBy("kind").agg(F.count("*").alias("n")).collect()}
    for k in ("added", "updated", "deleted", "reappeared", "unchanged", "already_deleted"):
        out.setdefault(k, 0)
    return out


def apply_release(spark, p: Params, plan: dict, src_h) -> dict:
    seq = plan["release_seq"]
    src_h.createOrReplaceTempView("adf_src_h")
    before = latest_version(spark, p.current)
    spark.sql(merge_sql(p, seq))
    publish_history(spark, p, seq, before)
    return {"current_table_version": latest_version(spark, p.current)}


def publish_change_log(spark, p: Params, seq: int) -> None:
    if seq == FIRST_RELEASE_SEQ:
        return  # the baseline is not a change: bootstrap writes no change-log rows for it either
    existing = spark.table(p.change_log).filter(f"release_seq = {seq}").limit(1).count()
    if existing:
        return  # re-run after a crash between MERGE and publish
    spark.sql(
        f"""INSERT INTO {p.change_log}
SELECT release_seq, release_version, PBKEY, status AS change_type, row_hash, reappeared, changed_at
FROM {p.current} WHERE release_seq = {seq}"""
    )


ARCHIVE_COLUMNS = SOURCE_COLUMNS + [
    "row_hash", "hash_spec_version", "status", "release_version", "release_seq", "changed_at", "reappeared"
]


def history_sql(p: Params, seq: int, prev_version: int) -> str:
    """Archive the live versions this release superseded (updated or deleted keys), read from the table version
    that existed before the release was applied. A resurrected key had only a tombstone, so it archives nothing."""
    cols = ", ".join(f"o.{c}" for c in ARCHIVE_COLUMNS)
    return f"""INSERT INTO {p.history}
SELECT {cols}, {seq} AS valid_to_seq, '{p.release_version}' AS valid_to_version
FROM (SELECT * FROM {p.current} VERSION AS OF {prev_version}) o
JOIN (SELECT {KEY_COLUMN} FROM {p.current} WHERE release_seq = {seq}) n ON o.{KEY_COLUMN} = n.{KEY_COLUMN}
WHERE o.status <> 'DELETED' AND o.release_seq < {seq}"""


def latest_version(spark, table: str) -> int:
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").collect()[0]["version"]


def publish_history(spark, p: Params, seq: int, prev_version: int | None = None) -> int:
    """Archive what release `seq` superseded. Idempotent: a re-run finds the rows already there.

    The apply step passes the table version it read just before the MERGE. Only the recovery path (a crash between the
    MERGE and this step) falls back to the previous release's pointer, which time travel can only reach until the next
    VACUUM, so it fails loudly instead of archiving nothing.
    """
    n = lambda: spark.table(p.history).filter(f"valid_to_seq = {seq}").count()  # noqa: E731
    if spark.table(p.history).filter(f"valid_to_seq = {seq}").limit(1).count():
        return n()
    if seq == 1:
        return 0  # the first release supersedes nothing
    if prev_version is None:
        prev = spark.sql(
            f"SELECT current_table_version FROM {p.release_log} WHERE release_seq = {seq - 1} AND state = 'COMPLETE'"
        ).collect()
        if not prev or prev[0][0] is None:
            raise GateError(f"release_seq {seq - 1} has no current_table_version: cannot archive the superseded versions")
        prev_version = prev[0][0]
    spark.sql(history_sql(p, seq, prev_version))
    return n()


def release_counts(spark, p: Params, seq: int) -> dict:
    rows = spark.sql(
        f"SELECT change_type, reappeared, count(*) n FROM {p.change_log} WHERE release_seq = {seq} GROUP BY 1, 2"
    ).collect()
    out = {"added": 0, "updated": 0, "deleted": 0, "reappeared": 0}
    for r in rows:
        key = {"ADDED": "added", "UPDATED": "updated", "DELETED": "deleted"}[r["change_type"]]
        out[key] += r["n"]
        if r["reappeared"]:
            out["reappeared"] += r["n"]
    return out


def fingerprint(df):
    from pyspark.sql import functions as F

    r = df.agg(
        F.count("*").alias("n"),
        F.sum(F.xxhash64(F.col(KEY_COLUMN), F.col("row_hash")).cast("decimal(38,0)")).alias("fp"),
    ).collect()[0]
    return r["n"], r["fp"]


def validate(spark, p: Params, seq: int, label: dict, src_h=None) -> dict:
    """Counts vs expectations; with src_h also row count + content fingerprint vs the pinned source."""
    counts = release_counts(spark, p, seq)
    if seq == FIRST_RELEASE_SEQ:  # a baseline has no added/updated/deleted to compare to
        expected = {"added": None, "updated": None, "deleted": None}
    else:
        expected = {
            "added": p.expect_added if p.expect_added is not None else label.get("vendor_added"),
            "updated": p.expect_updated if p.expect_updated is not None else label.get("vendor_updated"),
            "deleted": p.expect_deleted if p.expect_deleted is not None else label.get("vendor_deleted"),
        }
    problems = check_counts(counts, expected, p.deleted_tolerance)
    archived = spark.table(p.history).filter(f"valid_to_seq = {seq}").count()
    if archived != counts["updated"] + counts["deleted"]:
        problems.append(f"history has {archived} superseded versions, expected updated+deleted = {counts['updated'] + counts['deleted']}")
    live = spark.table(p.current).filter("status <> 'DELETED'")
    cur_fp = fingerprint(live)
    if src_h is not None:
        src_fp = fingerprint(src_h)
        if cur_fp != src_fp:
            problems.append(f"current != pinned source (rows/fingerprint): {cur_fp} vs {src_fp}")
    return {"counts": counts, "expected": expected, "problems": problems, "row_count": cur_fp[0]}


def rebuild_previous_state(spark, p: Params, seq: int, prev: dict) -> None:
    """Put adf_usa_current back to the state before release `seq` WITHOUT time travel (not first release).

    The vendor vacuums old versions of the share, and our own table keeps 7 days, so a re-marked release can be older
    than the RESTORE target. Everything needed is in our tables:
        rows UPDATED/DELETED by the release -> their previous live version is in adf_usa_history (valid_to_seq = seq)
        rows ADDED by the release           -> deleted again
        rows ADDED again after a delete     -> the tombstone comes back from the change log (the earlier DELETED row)
    Verified by the live row count matching the previous release's; on any failure the table is restored to the
    version it had when this started (our own, recent version) and the error is raised.
    """
    cur = p.current
    n = lambda where, t=cur: spark.table(t).filter(where).count()  # noqa: E731
    in_release = f"release_seq = {seq}"
    need_history = n(f"{in_release} AND status IN ('UPDATED', 'DELETED')")
    have_history = n(f"valid_to_seq = {seq}", p.history)
    if need_history != have_history:
        raise GateError(f"cannot rebuild before release_seq {seq}: history has {have_history} superseded versions, "
                        f"the release changed {need_history}")
    reappeared = n(f"{in_release} AND reappeared")
    tomb_sql = f"""SELECT {KEY_COLUMN}, release_version, release_seq, changed_at FROM (
  SELECT cl.{KEY_COLUMN}, cl.release_version, cl.release_seq, cl.changed_at,
         row_number() OVER (PARTITION BY cl.{KEY_COLUMN} ORDER BY cl.release_seq DESC) rn
  FROM {p.change_log} cl JOIN (SELECT {KEY_COLUMN} FROM {cur} WHERE {in_release} AND reappeared) k USING ({KEY_COLUMN})
  WHERE cl.release_seq < {seq} AND cl.change_type = 'DELETED') WHERE rn = 1"""
    if reappeared and spark.sql(tomb_sql).count() != reappeared:
        raise GateError(f"cannot rebuild before release_seq {seq}: no earlier DELETED change-log row for some of the "
                        f"{reappeared} re-added keys")
    pre_version = latest_version(spark, cur)
    try:
        cols = ", ".join(f"{c} = h.{c}" for c in ARCHIVE_COLUMNS if c != KEY_COLUMN)
        spark.sql(f"""MERGE INTO {cur} t USING (SELECT * FROM {p.history} WHERE valid_to_seq = {seq}) h
ON t.{KEY_COLUMN} = h.{KEY_COLUMN} WHEN MATCHED THEN UPDATE SET {cols}""")
        if reappeared:
            m = merge_parts(p, seq)
            spark.sql(f"""MERGE INTO {cur} t USING ({tomb_sql}) r ON t.{KEY_COLUMN} = r.{KEY_COLUMN}
WHEN MATCHED THEN UPDATE SET {m['null_attrs']}, row_hash = NULL, status = 'DELETED', reappeared = false,
  release_version = r.release_version, release_seq = r.release_seq, changed_at = r.changed_at,
  hash_spec_version = {HASH_SPEC_VERSION}""")
        spark.sql(f"DELETE FROM {cur} WHERE release_seq >= {seq}")  # what is left was ADDED by this release
        live = n("status <> 'DELETED'")
        if prev.get("source_row_count") is not None and live != prev["source_row_count"]:
            raise GateError(f"rebuild before release_seq {seq}: {live} live rows, release_seq {seq - 1} had "
                            f"{prev['source_row_count']}")
    except Exception:
        spark.sql(f"RESTORE TABLE {cur} TO VERSION AS OF {pre_version}")
        raise


def rollback_release(spark, p: Params) -> dict:
    """Undo the newest release: RESTORE current to the previous release's pointer, drop its change-log rows.

    Only the newest release can be rolled back. Rolling back the first release (the baseline) empties the table, as
    there is no earlier release to restore to. The release_log row is kept as ROLLED_BACK (audit) and the
    release can then be re-run.
    """
    log = sorted((r.asDict() for r in spark.table(p.release_log).collect()), key=lambda r: r["release_seq"])
    target = next((r for r in log if r["release_version"] == p.release_version), None)
    if not target:
        raise GateError(f"release {p.release_version} not in {p.release_log}")
    if target["release_seq"] != log[-1]["release_seq"]:
        raise GateError(f"{p.release_version} is not the newest release; only the newest can be rolled back")
    seq = target["release_seq"]
    first = not any(r["release_seq"] < seq for r in log)  # the baseline: nothing earlier to restore to
    prev = next((r for r in reversed(log) if r["release_seq"] == seq - 1 and r["state"] == "COMPLETE"), None)
    if not first and (not prev or prev["current_table_version"] is None):
        raise GateError(f"no rollback pointer: release_seq {seq - 1} is missing or has no current_table_version")
    restored = False
    method = "RESTORE"
    if spark.table(p.current).filter(f"release_seq >= {seq}").limit(1).count():
        if first:
            # The pre-release state is an empty table. DELETE (not TRUNCATE) keeps the Delta history, so the old
            # contents stay recoverable with RESTORE until VACUUM.
            spark.sql(f"DELETE FROM {p.current} WHERE release_seq >= {seq}")
        else:
            try:
                spark.sql(f"RESTORE TABLE {p.current} TO VERSION AS OF {prev['current_table_version']}")
            except Exception as e:  # noqa: BLE001
                if TIME_TRAVEL_EXPIRED not in str(e):
                    raise
                # Our own table no longer keeps that version (the vendor re-marked an old release): rebuild the
                # previous state from the history and change log instead of time travel.
                rebuild_previous_state(spark, p, seq, prev)
                method = "REBUILD"
        restored = True
    spark.sql(f"DELETE FROM {p.change_log} WHERE release_seq >= {seq}")
    spark.sql(f"DELETE FROM {p.history} WHERE valid_to_seq >= {seq}")
    _log_update(spark, p, state="ROLLED_BACK", current_table_version=None, finished_at=True)
    return {"release": p.release_version, "result": "rolled_back",
            "restored_to": prev["current_table_version"] if prev else None, "restored": restored,
            "rollback_method": method if restored else None}


def run_release(spark, p: Params) -> dict:
    """Entry point. Returns a JSON-serialisable result; raises GateError / RuntimeError on failure."""
    plan = plan_release(spark, p)
    if plan["noop"]:
        return {"release": p.release_version, "result": "noop", "reason": plan["reason"]}
    label, seq = plan["label"], plan["release_seq"]
    pin = label["source_delta_version"]

    src = read_source(spark, p, pin)
    gates = gate_source(spark, p, src, label)
    src_h = hashed_source(src)

    if p.dry_run:
        return {"release": p.release_version, "result": "dry_run", "release_seq": seq, "pin": pin, "gates": gates,
                "diff_preview": diff_preview(spark, p, src_h)}

    if not plan["existing_log"]:
        spark.sql(
            f"""INSERT INTO {p.release_log} (release_version, release_seq, run_id, state, source_delta_version,
                source_row_count, hash_spec_version, started_at)
            VALUES ('{p.release_version}', {seq}, '{p.run_id}', 'STARTED', {pin}, {gates['source_rows']},
                    {HASH_SPEC_VERSION}, current_timestamp())"""
        )
    else:
        _log_update(spark, p, run_id=p.run_id, state="STARTED", error=None, source_delta_version=pin,
                    source_row_count=gates["source_rows"])

    try:
        already = spark.table(p.current).filter(f"release_seq = {seq}").limit(1).count() > 0
        applied = {} if already else apply_release(spark, p, plan, src_h)
        if applied:
            _log_update(spark, p, state="APPLIED", current_table_version=applied["current_table_version"])
        publish_change_log(spark, p, seq)
        publish_history(spark, p, seq)  # no-op after apply_release; recovers a crash between the MERGE and the archive
        v = validate(spark, p, seq, label, src_h)
        if v["problems"]:
            raise RuntimeError("validation failed: " + "; ".join(v["problems"]))
        c = v["counts"]
        # The baseline's log row carries NULL counts (as bootstrap writes it); gold.adf_usa_versions then shows the label's.
        nul = seq == FIRST_RELEASE_SEQ
        _log_update(spark, p, state="COMPLETE", added=None if nul else c["added"], updated=None if nul else c["updated"],
                    deleted=None if nul else c["deleted"],
                    method=p.method, fallback_reason=p.fallback_reason, audit="PASSED", finished_at=True)
        return {"release": p.release_version, "result": "complete", "release_seq": seq, "pin": pin, "gates": gates,
                "counts": c, "expected": v["expected"], "row_count": v["row_count"], **applied}
    except Exception as e:  # record, then re-raise
        _log_update(spark, p, state="FAILED", error=str(e)[:900], finished_at=True)
        raise


def to_json(result: dict) -> str:
    return json.dumps(result, default=str)
