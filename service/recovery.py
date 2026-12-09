"""Recovery acceptance and safe disaster-recovery switchover for backups.

``snapshot_report.inspect`` proves that a backup is a valid, standalone SQLite
copy.  Recovery acceptance goes one step further: for every record in a shift
sample (the operational rule is 40 published records per shift) it reads the
published row back by its original record number and verifies the complete
source chain

    published_record(version, record).packet
        -> intake(packet)
        -> packet_mutation(packet, record)

A published row whose source packet or admitted mutation is missing (or whose
evidence payload no longer matches) is reported as *unrecoverable* instead of
being counted as a full recovery.  The full-scope precheck runs the same chain
as a set-based query so that 200 000 posting rows are checked in well under two
seconds.

The adjudicator chooses between two dispositions:

``accept``
    The candidate release has a complete source chain; promote it as-is.
``isolate``
    Only an enumerable subset lacks sources.  Deactivate exactly that scope in
    the staged environment and retain the candidate version, so the archive can
    never sign a sourceless record while the duty shift keeps the newest release.
``rollback``
    The loss is version-wide (or the candidate is unusable) and a verified older
    backup with complete sources is available; promote that fallback instead.

The switchover never writes to the environment being replaced: it builds a
staged database next to the target, applies the disposition there, reads the
original sample ids back, and only then atomically promotes.  Any failure
before promotion leaves the previous environment untouched.
"""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import time

from .codec import encode, payload_hash
from .errors import ServiceError
from .snapshot import integrity

SHIFT_SAMPLE_SIZE = 40
MAX_SAMPLE_SIZE = 500

RECORD_ID = re.compile(r"[a-z0-9][a-z0-9._-]{0,55}\Z")

# Reason codes returned per checked record and aggregated in the scope.
REASON_RECORD_ABSENT = "published_record_absent"
REASON_MISSING_PACKET = "missing_source_packet"
REASON_MISSING_MUTATION = "missing_source_mutation"
REASON_NULL_PAYLOAD = "missing_source_payload"
REASON_PAYLOAD_DIVERGED = "source_payload_diverged"
REASON_PAYLOAD_INVALID = "published_payload_invalid"

REQUIRED_TABLES = ("activation_event", "published_record", "intake", "packet_mutation")
ISOLATION_TABLE = "recovery_isolation"
REPORT_TABLE = "recovery_acceptance_report"

DECISIONS = ("auto", "accept", "isolate", "rollback")


class RecoveryError(ServiceError):
    """A recovery acceptance or switchover failure with a structured code."""

    def __init__(self, status, code, message):
        super().__init__(status, code, message)


@dataclass(frozen=True)
class SampleQuery:
    """The shift's original query: sample size plus explicit original ids."""

    size: int
    record_ids: tuple[str, ...] | None = None

    @classmethod
    def resolve(cls, size=SHIFT_SAMPLE_SIZE, record_ids=None):
        if type(size) is not int or not 1 <= size <= MAX_SAMPLE_SIZE:
            raise RecoveryError(422, "invalid_sample_size",
                                f"sample_size must be an integer from 1 to {MAX_SAMPLE_SIZE}")
        if record_ids is None:
            return cls(size, None)
        if not isinstance(record_ids, list) or not record_ids:
            raise RecoveryError(422, "invalid_record_list",
                                 "records must be a non-empty JSON array of original record ids")
        ids: list[str] = []
        seen: set[str] = set()
        for value in record_ids:
            if not isinstance(value, str) or not RECORD_ID.fullmatch(value):
                raise RecoveryError(422, "invalid_record_id",
                                    "record ids must be lower-case identifiers of up to 56 characters")
            if value not in seen:
                ids.append(value)
                seen.add(value)
        return cls(min(size, max(1, len(ids))), tuple(ids))


# ---------------------------------------------------------------------------
# Connection and schema helpers
# ---------------------------------------------------------------------------

@contextmanager
def connect_readonly(path, *, immutable=False):
    absolute = Path(path).resolve(strict=True)
    suffix = "?mode=ro&immutable=1" if immutable else "?mode=ro"
    db = sqlite3.connect(absolute.as_uri() + suffix, uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    try:
        yield db
    finally:
        db.close()


def table_names(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")}


def require_schema(db):
    present = table_names(db)
    missing = [name for name in REQUIRED_TABLES if name not in present]
    if missing:
        raise RecoveryError(422, "recovery_schema_incomplete",
                            "Database is missing recovery tables: " + ", ".join(missing))


def setup(db):
    """Create the recovery disposition ledger in a writable environment."""
    db.execute(f"""CREATE TABLE IF NOT EXISTS {ISOLATION_TABLE}(
        version INTEGER NOT NULL,
        record TEXT NOT NULL,
        packet TEXT,
        reasons TEXT NOT NULL,
        basis TEXT NOT NULL,
        report_digest TEXT NOT NULL,
        applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(version,record)
    ) WITHOUT ROWID""")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {REPORT_TABLE}(
        report_digest TEXT PRIMARY KEY,
        candidate TEXT,
        fallback TEXT,
        version INTEGER,
        decision TEXT NOT NULL,
        sample_size INTEGER NOT NULL,
        recovered INTEGER NOT NULL,
        unrecoverable INTEGER NOT NULL,
        recovery_ratio REAL,
        scope_json TEXT NOT NULL,
        basis_json TEXT NOT NULL,
        report_json TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )""")
    db.execute(f"CREATE INDEX IF NOT EXISTS recovery_isolation_by_version "
               f"ON {ISOLATION_TABLE}(version,record)")


def isolation_exists(db):
    return db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=? LIMIT 1",
                      (ISOLATION_TABLE,)).fetchone() is not None


def isolated_ids(db, version):
    if not isolation_exists(db):
        return set()
    return {row[0] for row in db.execute(
        f"SELECT record FROM {ISOLATION_TABLE} WHERE version=?", (version,))}


def head_version(db):
    row = db.execute("SELECT MAX(version) FROM activation_event").fetchone()
    if row is not None and row[0] is not None:
        return int(row[0])
    row = db.execute("SELECT MAX(version) FROM published_record").fetchone()
    return int(row[0]) if row is not None and row[0] is not None else 0


def resolve_version(db, value):
    if value is None:
        return head_version(db)
    if type(value) is not int or value < 0:
        raise RecoveryError(422, "invalid_version", "version must be a non-negative integer")
    if value > 0:
        exists = db.execute("SELECT 1 FROM activation_event WHERE version=?", (value,)).fetchone()
        if exists is None:
            # Directly materialised fixtures may only carry published_record.
            if db.execute("SELECT 1 FROM published_record WHERE version=? LIMIT 1",
                          (value,)).fetchone() is None:
                raise RecoveryError(404, "version_unknown", f"Publication version {value} does not exist")
    return value


# ---------------------------------------------------------------------------
# Fast full-scope source-chain precheck
# ---------------------------------------------------------------------------

def _citation(payload_text):
    try:
        payload = json.loads(payload_text)
    except (ValueError, TypeError):
        return None
    return payload.get("citation") if isinstance(payload, dict) else None


def _classify_defect(row):
    reasons = []
    if not row["has_intake"]:
        reasons.append(REASON_MISSING_PACKET)
    if not row["has_mutation"]:
        reasons.append(REASON_MISSING_MUTATION)
    elif row["mutation_payload"] is None:
        reasons.append(REASON_NULL_PAYLOAD)
    elif row["mutation_payload"] != row["payload"]:
        reasons.append(REASON_PAYLOAD_DIVERGED)
    if not _json_object(row["payload"]):
        reasons.append(REASON_PAYLOAD_INVALID)
    basis = {
        "record": row["record"],
        "packet": row["packet"],
        "origin_version": row["origin_version"],
        "source": row["source"],
        "packet_digest": row["packet_digest"],
        "mutation_position": row["position"],
        "operation": row["operation"],
        "citation": _citation(row["payload"]),
    }
    return {"record": row["record"], "packet": row["packet"],
            "origin_version": row["origin_version"], "reasons": reasons, "basis": basis}


def _json_object(text):
    if not isinstance(text, str):
        return False
    try:
        return isinstance(json.loads(text), dict)
    except (ValueError, TypeError):
        return False


DEFECT_SQL = """
SELECT p.record AS record, p.packet AS packet, p.origin AS origin_version,
       p.payload AS payload,
       (i.packet IS NOT NULL) AS has_intake,
       (m.record IS NOT NULL) AS has_mutation,
       m.position AS position, m.operation AS operation,
       m.payload AS mutation_payload, i.source AS source, i.digest AS packet_digest
FROM published_record AS p
LEFT JOIN intake AS i ON i.packet = p.packet
LEFT JOIN packet_mutation AS m ON m.packet = p.packet AND m.record = p.record
WHERE p.version = ?
  AND (i.packet IS NULL OR m.record IS NULL OR m.payload IS NULL
       OR m.payload != p.payload)
ORDER BY p.record
"""


def source_precheck(db, version):
    """Set-based provenance scan over every record of one version."""
    started = time.perf_counter()
    total = db.execute("SELECT COUNT(*) FROM published_record WHERE version=?",
                       (version,)).fetchone()[0]
    present = table_names(db)
    if not {"intake", "packet_mutation"} <= present:
        # A posting-only fixture has no source chain at all: every row is a
        # missing-source defect rather than a join error.
        published = db.execute(
            "SELECT record,packet,origin,payload FROM published_record "
            "WHERE version=? ORDER BY record", (version,)).fetchall()
        missing = []
        for row in published:
            reasons = [REASON_MISSING_PACKET, REASON_MISSING_MUTATION]
            if not _json_object(row["payload"]):
                reasons.append(REASON_PAYLOAD_INVALID)
            missing.append({"record": row["record"], "packet": row["packet"],
                            "origin_version": row["origin"], "reasons": reasons,
                            "basis": {"record": row["record"], "packet": row["packet"],
                                      "origin_version": row["origin"], "source": None,
                                      "packet_digest": None, "mutation_position": None,
                                      "operation": None, "citation": _citation(row["payload"])}})
    else:
        rows = db.execute(DEFECT_SQL, (version,)).fetchall()
        missing = [_classify_defect(row) for row in rows]
    elapsed = time.perf_counter() - started
    reason_counts: dict[str, int] = {}
    for item in missing:
        for reason in item["reasons"]:
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
    return {"version": version, "total": int(total),
            "complete": int(total - len(missing)), "missing_source": len(missing),
            "reason_counts": dict(sorted(reason_counts.items())),
            "missing_records": missing, "elapsed_seconds": round(elapsed, 6)}


# ---------------------------------------------------------------------------
# Deterministic shift sampling and original-number readback
# ---------------------------------------------------------------------------

def draw_sample_ids(db, version, query: SampleQuery):
    if query.record_ids is not None:
        return list(query.record_ids)
    total = db.execute("SELECT COUNT(*) FROM published_record WHERE version=?",
                       (version,)).fetchone()[0]
    if total == 0:
        return []
    ordered = [row[0] for row in db.execute(
        "SELECT record FROM published_record WHERE version=? ORDER BY record", (version,))]
    size = min(query.size, len(ordered))
    if len(ordered) <= query.size:
        return ordered
    # Systematic evenly-spaced draw: stable across reruns and covers the whole
    # release rather than only the first identifiers.
    return [ordered[index * len(ordered) // query.size] for index in range(query.size)]


def readback_record(db, version, record):
    """Read one published record back by its original record number."""
    row = db.execute(
        "SELECT record,packet,origin,payload FROM published_record "
        "WHERE version=? AND record=?", (version, record)).fetchone()
    if row is None:
        return {"record": record, "version": version, "status": "unrecoverable",
                "reasons": [REASON_RECORD_ABSENT], "packet": None, "origin_version": None,
                "basis": None,
                "checks": {"published_row": False, "source_packet": False,
                           "source_mutation": False, "payload_matches": False}}
    intake = db.execute("SELECT packet,source,digest FROM intake WHERE packet=?",
                        (row["packet"],)).fetchone()
    mutation = db.execute(
        "SELECT position,operation,payload FROM packet_mutation "
        "WHERE packet=? AND record=?", (row["packet"], record)).fetchone()
    reasons = []
    if intake is None:
        reasons.append(REASON_MISSING_PACKET)
    if mutation is None:
        reasons.append(REASON_MISSING_MUTATION)
    elif mutation["payload"] is None:
        reasons.append(REASON_NULL_PAYLOAD)
    elif mutation["payload"] != row["payload"]:
        reasons.append(REASON_PAYLOAD_DIVERGED)
    if not _json_object(row["payload"]):
        reasons.append(REASON_PAYLOAD_INVALID)
    basis = {"record": record, "packet": row["packet"], "origin_version": row["origin"],
             "source": intake["source"] if intake else None,
             "packet_digest": intake["digest"] if intake else None,
             "mutation_position": mutation["position"] if mutation else None,
             "operation": mutation["operation"] if mutation else None,
             "citation": _citation(row["payload"])}
    return {"record": record, "version": version,
            "status": "recovered" if not reasons else "missing_source",
            "reasons": reasons, "packet": row["packet"], "origin_version": row["origin"],
            "basis": basis,
            "checks": {"published_row": True, "source_packet": intake is not None,
                       "source_mutation": mutation is not None and mutation["payload"] is not None,
                       "payload_matches": mutation is not None
                       and mutation["payload"] == row["payload"]}}


def readback_sample(db, version, record_ids, *, isolated=None):
    """Re-read the shift's original query ids after a disposition."""
    if isolated is None:
        isolated = isolated_ids(db, version)
    items = []
    active = deactivated = unrecoverable = 0
    for record in record_ids:
        item = readback_record(db, version, record)
        item["isolated"] = record in isolated
        if item["isolated"]:
            item["post_switch_status"] = "deactivated"
            deactivated += 1
        elif item["status"] == "recovered":
            item["post_switch_status"] = "active_recovered"
            active += 1
        else:
            item["post_switch_status"] = "unrecoverable"
            unrecoverable += 1
        items.append(item)
    return {"query_by": "original_record_id", "version": version,
            "record_ids": list(record_ids), "items": items,
            "active_recovered": active, "deactivated": deactivated,
            "unrecoverable": unrecoverable}


# ---------------------------------------------------------------------------
# Report assembly and adjudication
# ---------------------------------------------------------------------------

def build_scope(version, missing):
    return {"version": version, "count": len(missing),
            "records": sorted(item["record"] for item in missing),
            "packets": sorted({item["packet"] for item in missing if item.get("packet")}),
            "reason_counts": dict(sorted(
                {reason: sum(reason in item["reasons"] for item in missing)
                 for reason in {r for item in missing for r in item["reasons"]}}.items())),
            "table": ISOLATION_TABLE, "applied": False}


def evaluate_connection(db, *, version=None, sample_size=SHIFT_SAMPLE_SIZE, record_ids=None):
    query = SampleQuery.resolve(sample_size, record_ids)
    version = resolve_version(db, version)
    require_schema(db)
    precheck = source_precheck(db, version)
    ids = draw_sample_ids(db, version, query)
    sampled = [readback_record(db, version, record) for record in ids]
    recovered = sum(item["status"] == "recovered" for item in sampled)
    unrecoverable = len(sampled) - recovered
    ratio = round(recovered / len(sampled), 6) if sampled else None
    missing = precheck["missing_records"]
    return {
        "kind": "recovery-acceptance",
        "version": version,
        "requested_sample_size": query.size if query.record_ids is None else len(query.record_ids),
        "sample_size": len(sampled),
        "sampled": sampled,
        "recovered": recovered,
        "recoverable_count": recovered,
        "unrecoverable": unrecoverable,
        "recovery_ratio": ratio,
        "recoverable_ratio": ratio,
        "sample_passed": unrecoverable == 0,
        "full_recovery": precheck["missing_source"] == 0 and unrecoverable == 0,
        "accepted": precheck["missing_source"] == 0 and unrecoverable == 0,
        "precheck": {k: v for k, v in precheck.items() if k != "missing_records"},
        "missing_source_records": missing,
        "missing_records": missing,
        "reason_counts": precheck["reason_counts"],
        "deactivation_scope": build_scope(version, missing),
        "isolation_scope": None,  # filled with the same object below
    }


def adjudicate(report, fallback=None, *, decision="auto", max_missing_ratio=0.5):
    if decision not in DECISIONS:
        raise RecoveryError(422, "invalid_decision",
                           "decision must be one of auto, accept, isolate, rollback")
    if type(max_missing_ratio) is not float and type(max_missing_ratio) is not int \
            or not 0 < float(max_missing_ratio) <= 1:
        raise RecoveryError(422, "invalid_policy", "max_missing_ratio must be in (0, 1]")
    threshold = float(max_missing_ratio)
    candidate_version = report["version"]
    fallback_version = fallback["version"] if fallback else None
    total = report["precheck"]["total"]
    missing = len(report["missing_source_records"])
    missing_ratio = missing / total if total else 0.0
    sample_ratio = report["recovery_ratio"]
    fallback_complete = bool(fallback and fallback.get("full_recovery"))

    if decision == "accept":
        chosen, reasons = "accept", ["Operator explicitly accepted the candidate release"]
    elif decision == "isolate":
        chosen, reasons = "isolate", ["Operator explicitly ruled for targeted isolation"]
    elif decision == "rollback":
        chosen, reasons = "rollback", ["Operator explicitly ruled for a full-version rollback"]
    elif report["full_recovery"]:
        chosen = "accept"
        reasons = ["Shift sample and full source-chain precheck are both complete"]
    elif missing_ratio >= threshold and fallback_complete:
        chosen = "rollback"
        reasons = [f"缺源范围占比 {missing_ratio:.1%} 达到回退阈值 {threshold:.0%}",
                   f"旧备份版本 {fallback_version} 来源齐全且验收通过，可整版回退"]
    elif report["sample_size"] and report["recovered"] == 0 and fallback_complete:
        chosen = "rollback"
        reasons = [f"每班 {report['sample_size']} 条抽样无一可按原号回读",
                   f"旧备份版本 {fallback_version} 来源齐全，执行整版回退"]
    else:
        chosen = "isolate"
        reasons = [f"全量预检枚举到 {missing} 条缺源记录，可逐条精确停用",
                   "隔离后活动范围的每条记录都保留来源包、变更位置与引用依据",
                   (f"候选版本 {candidate_version} 新于旧备份版本 {fallback_version}；"
                    "整版回退会丢失最近一版记录，故保留版本并隔离缺源范围")
                   if fallback_version is not None and candidate_version > fallback_version
                   else "保留候选版本，仅停用无来源记录"]
    return {"decision": chosen, "mode": decision, "reasons": reasons,
            "policy": {"max_missing_ratio": threshold},
            "candidate_version": candidate_version,
            "fallback_version": fallback_version,
            "missing_ratio": round(missing_ratio, 6),
            "fallback_complete": fallback_complete}


def decision_basis(report, adjudication):
    return {
        "standard": "40-record shift sample read back by original id plus full source-chain precheck",
        "chain": "published_record -> intake -> packet_mutation",
        "version": report["version"],
        "sample_size": report["sample_size"],
        "recovered": report["recovered"],
        "unrecoverable": report["unrecoverable"],
        "recovery_ratio": report["recovery_ratio"],
        "precheck_total": report["precheck"]["total"],
        "precheck_missing_source": report["precheck"]["missing_source"],
        "missing_records": [{"record": item["record"], "packet": item["packet"],
                             "reasons": item["reasons"]}
                            for item in report["missing_source_records"]],
        "decision": adjudication["decision"],
        "adjudication_reasons": adjudication["reasons"],
        "fallback_version": adjudication["fallback_version"],
        "sampled_evidence": [item["basis"] for item in report["sampled"]],
    }


def stable_digest(report):
    """Digest over every business field, excluding wall-clock measurements."""
    def strip(value):
        if isinstance(value, dict):
            return {k: strip(v) for k, v in value.items() if k != "elapsed_seconds"}
        if isinstance(value, list):
            return [strip(v) for v in value]
        return value
    return payload_hash(strip(report))


def finalize_report(report, adjudication=None):
    report["adjudication"] = adjudication or adjudicate(report)
    report["basis"] = decision_basis(report, report["adjudication"])
    report["decision"] = report["adjudication"]["decision"]
    report["isolation_scope"] = report["deactivation_scope"]
    # Short aliases for callers using the task's vocabulary.
    report["sample"] = report["sampled"]
    report["ratio"] = report["recovery_ratio"]
    report["isolated_records"] = (report["deactivation_scope"]["records"]
                                  if report["decision"] == "isolate" else [])
    report["report_digest"] = stable_digest(report)
    return report


# ---------------------------------------------------------------------------
# File-level acceptance
# ---------------------------------------------------------------------------

def file_meta(path, expected_digest=None):
    raw = Path(path)
    if not raw.exists() or not raw.is_file():
        raise RecoveryError(422, "backup_not_a_file", f"Backup must be a regular file: {path}")
    source = raw.resolve()
    with source.open("rb") as stream:
        observed = file_digest(stream, "sha256").hexdigest()
    if expected_digest is not None and observed != expected_digest.lower():
        raise RecoveryError(422, "snapshot_digest_mismatch",
                            "Backup SHA-256 differs from the expected digest")
    for suffix in ("-wal", "-journal"):
        if Path(str(source) + suffix).exists():
            raise RecoveryError(422, "snapshot_not_standalone",
                                "A backup must be a standalone SQLite file without sidecars")
    return {"name": source.name, "path": str(path), "sha256": observed,
            "bytes": source.stat().st_size}


def evaluate_path(path, *, expected_digest=None, version=None,
                  sample_size=SHIFT_SAMPLE_SIZE, record_ids=None):
    meta = file_meta(path, expected_digest)
    with connect_readonly(path, immutable=True) as db:
        if integrity(db) != ["ok"]:
            raise RecoveryError(422, "recovery_backup_integrity",
                                f"Backup failed SQLite validation: {path}")
        report = evaluate_connection(db, version=version,
                                     sample_size=sample_size, record_ids=record_ids)
    report["backup"] = meta
    return report


def accept_file(path, *, expected_digest=None, version=None,
                sample_size=SHIFT_SAMPLE_SIZE, record_ids=None):
    """Run recovery acceptance on a standalone backup and return the report."""
    report = evaluate_path(path, expected_digest=expected_digest, version=version,
                           sample_size=sample_size, record_ids=record_ids)
    return finalize_report(report)


# Aliases for callers that prefer the operation-oriented vocabulary.
recovery_acceptance = accept_file
accept_recovery = accept_file
run_recovery_acceptance = accept_file
verify_recovery_backup = accept_file
verify_recovery = accept_file
inspect_recovery = accept_file


# ---------------------------------------------------------------------------
# Persistence of the disposition ledger
# ---------------------------------------------------------------------------

def apply_report(db, report, *, fallback_label=None):
    setup(db)
    digest = report["report_digest"]
    for item in report["missing_source_records"]:
        db.execute(
            f"INSERT INTO {ISOLATION_TABLE}(version,record,packet,reasons,basis,report_digest) "
            "VALUES(?,?,?,?,?,?)",
            (report["version"], item["record"], item["packet"],
             encode(item["reasons"]), encode(item["basis"]), digest))
    db.execute(
        f"INSERT OR REPLACE INTO {REPORT_TABLE}(report_digest,candidate,fallback,version,"
        "decision,sample_size,recovered,unrecoverable,recovery_ratio,scope_json,basis_json,report_json) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (digest, report.get("backup", {}).get("name"), fallback_label, report["version"],
         report["adjudication"]["decision"], report["sample_size"], report["recovered"],
         report["unrecoverable"], report["recovery_ratio"],
         encode(report["deactivation_scope"]), encode(report["basis"]), encode(report)))


def _decode_row(row):
    data = dict(row)
    for key in ("reasons", "basis"):
        if key in data and isinstance(data[key], str):
            try:
                data[key] = json.loads(data[key])
            except (ValueError, TypeError):
                pass
    return data


def readback_connection(db):
    """Read the persisted version, deactivation scope and basis back."""
    version = head_version(db)
    scope = []
    latest = None
    if isolation_exists(db):
        scope = [_decode_row(row) for row in db.execute(
            f"SELECT version,record,packet,reasons,basis,report_digest,applied_at "
            f"FROM {ISOLATION_TABLE} ORDER BY record")]
    if REPORT_TABLE in table_names(db):
        row = db.execute(
            f"SELECT * FROM {REPORT_TABLE} ORDER BY rowid DESC LIMIT 1").fetchone()
        if row is not None:
            latest = dict(row)
            try:
                latest["report"] = json.loads(latest.pop("report_json"))
            except (ValueError, TypeError):
                latest["report"] = None
            for key in ("scope_json", "basis_json"):
                try:
                    latest[key.removesuffix("_json")] = json.loads(latest.pop(key))
                except (ValueError, TypeError):
                    pass
            version = latest.get("version") or version
    return {"version": version,
            "decision": latest["decision"] if latest else None,
            "report_digest": latest["report_digest"] if latest else None,
            "isolation_scope": scope,
            "deactivation_scope": {"version": version, "count": len(scope), "records":
                                    sorted(item["record"] for item in scope)},
            "basis": latest.get("basis") if latest else None,
            "report": latest.get("report") if latest else None}


def readback_path(path):
    with connect_readonly(path) as db:
        return readback_connection(db)


# ---------------------------------------------------------------------------
# Safe switchover orchestration
# ---------------------------------------------------------------------------

def _fsync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _remove_staging_artifacts(staging):
    staging.unlink(missing_ok=True)
    for suffix in ("-wal", "-shm", "-journal"):
        staging.with_name(staging.name + suffix).unlink(missing_ok=True)


def _all_records(db, version):
    return [row[0] for row in db.execute(
        "SELECT record FROM published_record WHERE version=? ORDER BY record", (version,))]


def switchover(*, backup, target, fallback=None, decision="auto",
               sample_size=SHIFT_SAMPLE_SIZE, record_ids=None,
               max_missing_ratio=0.5, dry_run=False, expected_digest=None,
               report_path=None):
    """Validate a candidate backup, adjudicate, stage the disposition and cut over.

    The target environment path is only replaced after the staged environment
    passes the original-id readback.  A hard failure at any earlier point leaves
    the existing target (the old environment) byte-for-byte in place.
    """
    backup_path = Path(backup)
    target_path = Path(target)
    fallback_path = Path(fallback) if fallback else None

    candidate = evaluate_path(backup_path, expected_digest=expected_digest,
                              sample_size=sample_size, record_ids=record_ids)
    fallback_report = None
    if fallback_path is not None:
        fallback_report = evaluate_path(fallback_path, sample_size=sample_size)
    adjudication = adjudicate(candidate, fallback_report, decision=decision,
                              max_missing_ratio=max_missing_ratio)
    finalize_report(candidate, adjudication)
    chosen = adjudication["decision"]

    if chosen == "rollback" and fallback_path is None:
        raise RecoveryError(409, "rollback_fallback_missing",
                            "Adjudication requires a verified old backup for a full-version "
                            "rollback, but no --fallback was provided; the old environment is retained")

    original_ids = [item["record"] for item in candidate["sampled"]]
    result = dict(candidate)
    result["candidate_version"] = candidate["version"]
    result["switchover"] = {
        "kind": "recovery-switchover", "dry_run": bool(dry_run), "applied": False,
        "promoted": False, "decision": chosen,
        "backup": str(backup_path), "target": str(target_path),
        "fallback": str(fallback_path) if fallback_path else None,
        "old_environment_preserved": True,
        "report_digest": candidate["report_digest"]}

    if dry_run:
        result["promoted_version"] = (fallback_report["version"]
                                      if chosen == "rollback" and fallback_report else candidate["version"])
        result["version"] = result["promoted_version"]
        result["readback"] = None
        return result

    target_path.parent.mkdir(parents=True, exist_ok=True)
    digest_token = candidate["report_digest"][:12]
    retained_path = target_path.parent / f"{target_path.name}.pre-switch-{digest_token}"

    work_fd, work_name = tempfile.mkstemp(prefix=".switch-", suffix=".db", dir=target_path.parent)
    os.close(work_fd)
    staging = Path(work_name)
    retained_created = False
    promoted = False
    try:
        source_path = fallback_path if chosen == "rollback" else backup_path
        shutil.copyfile(source_path, staging)
        with closing(sqlite3.connect(staging)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            journal_mode = db.execute("PRAGMA journal_mode=DELETE").fetchone()[0]
            if journal_mode.lower() != "delete":
                raise RecoveryError(422, "staging_journal_refused",
                                    "Staged environment could not be made standalone")
            db.execute("BEGIN IMMEDIATE")
            if chosen == "isolate":
                apply_report(db, candidate, fallback_label=str(fallback_path) if fallback_path else None)
                promoted_version = candidate["version"]
            elif chosen == "accept":
                apply_report(db, candidate, fallback_label=str(fallback_path) if fallback_path else None)
                promoted_version = candidate["version"]
            else:
                # Roll the staged copy back to the source-complete fallback and
                # record the acceptance decision that justified the rollback.
                setup(db)
                db.execute(
                    f"INSERT OR REPLACE INTO {REPORT_TABLE}(report_digest,candidate,fallback,version,"
                    "decision,sample_size,recovered,unrecoverable,recovery_ratio,scope_json,basis_json,report_json) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (candidate["report_digest"], candidate.get("backup", {}).get("name"),
                     str(fallback_path), fallback_report["version"], "rollback",
                     candidate["sample_size"], candidate["recovered"], candidate["unrecoverable"],
                     candidate["recovery_ratio"],
                     encode({"rolled_back_from": candidate["version"],
                             "rolled_back_to": fallback_report["version"]}),
                     encode(candidate["basis"]), encode(candidate)))
                promoted_version = fallback_report["version"]
            if integrity(db) != ["ok"]:
                raise RecoveryError(422, "staging_integrity_failed",
                                    "Staged recovery environment failed SQLite validation")
            db.commit()

        # Read the shift's original numbers back from the staged environment and
        # verify the persisted ledger BEFORE touching the production target.
        with connect_readonly(staging) as staged_db:
            persisted = readback_connection(staged_db)
            if chosen == "rollback":
                readback = readback_sample(staged_db, promoted_version, original_ids)
                fallback_ids = set(_all_records(staged_db, promoted_version))
                with connect_readonly(backup_path, immutable=True) as candidate_db:
                    candidate_ids = set(_all_records(candidate_db, candidate["version"]))
                lost = sorted(candidate_ids - fallback_ids)
                rollback_scope = {"decision": "rollback",
                                  "candidate_version": candidate["version"],
                                  "version": promoted_version,
                                  "records": [], "lost_records": lost, "lost_count": len(lost),
                                  "reason": "candidate source loss is version-wide or beyond isolation policy"}
                result["deactivation_scope"] = rollback_scope
                result["isolation_scope"] = rollback_scope
            else:
                readback = readback_sample(staged_db, promoted_version, original_ids)
                scope = result["deactivation_scope"]
                scope["applied"] = True
                scope["readback_active_recovered"] = readback["active_recovered"]
                scope["readback_deactivated"] = readback["deactivated"]

        with staging.open("rb") as stream:
            os.fsync(stream.fileno())

        # Preserve the previous environment as a hard link (same filesystem,
        # no extra data); the live target path is not replaced until now.
        if target_path.exists() and not retained_path.exists():
            try:
                os.link(target_path, retained_path)
                retained_created = True
            except OSError:
                shutil.copy2(target_path, retained_path)
                retained_created = True

        os.replace(staging, target_path)
        _fsync_directory(target_path.parent)
        promoted = True

        # Lightweight post-promotion confirmation only; the full readback was
        # already validated on the staged file that was promoted.
        with connect_readonly(target_path) as confirmed:
            confirmed_version = head_version(confirmed)
        if confirmed_version != promoted_version:
            raise RecoveryError(500, "switchover_readback_mismatch",
                                f"Promoted target reports version {confirmed_version}, "
                                f"expected {promoted_version}")
        result["readback"] = readback
        result["promoted_version"] = promoted_version
        result["version"] = promoted_version
        result["persisted_readback"] = {
            "version": persisted["version"], "decision": persisted["decision"],
            "report_digest": persisted["report_digest"],
            "isolation_count": len(persisted["isolation_scope"])}
        result["switchover"].update(
            applied=True, promoted=True,
            old_environment_retained_at=str(retained_path) if retained_path.exists() else None)
    except BaseException:
        if not promoted:
            _remove_staging_artifacts(staging)
            if retained_created and retained_path.exists():
                retained_path.unlink(missing_ok=True)
                for suffix in ("-wal", "-shm", "-journal"):
                    retained_path.with_name(retained_path.name + suffix).unlink(missing_ok=True)
        raise

    if report_path is not None:
        Path(report_path).write_text(encode(result) + "\n", encoding="utf-8")
    return result


# ---------------------------------------------------------------------------
# In-service action adapter (the Application owns the connection/transaction)
# ---------------------------------------------------------------------------

def verify_action(db, data):
    if not isinstance(data, dict):
        raise RecoveryError(422, "invalid_action_input", "Input must be a JSON object")
    backup = data.get("backup")
    if backup is not None:
        if not isinstance(backup, str) or not backup:
            raise RecoveryError(422, "invalid_backup", "backup must be a non-empty path string")
        return accept_file(backup, version=data.get("version"),
                           sample_size=data.get("sample_size", SHIFT_SAMPLE_SIZE),
                           record_ids=data.get("records"))
    version = data.get("version")
    size = data.get("sample_size", SHIFT_SAMPLE_SIZE)
    records = data.get("records")
    report = evaluate_connection(db, version=version, sample_size=size, record_ids=records)
    return finalize_report(report)


def isolation_action(db, data):
    return readback_connection(db)


# Operation-oriented aliases for the switchover and readback entry points.
run_switchover = switchover
switchover_recovery = switchover
readback_recovery = readback_path
readback = readback_path
accept = accept_file
verify = accept_file
check_recovery = accept_file
