#!/usr/bin/env python3
"""End-to-end DR recovery-acceptance walkthrough (operator-facing demo).

Builds the narrative scenario in a temporary directory and drives the real CLI
subcommands:

    recovery-acceptance -> recovery-switchover (adjudicated isolate)
    -> recovery-readback -> a failed switchover that preserves the old target

Run from the repository root:  python3 examples/dr_recovery_demo.py
"""
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from service.application import Application  # noqa: E402
from service.domain import workflow  # noqa: E402
from service import snapshot  # noqa: E402


def entry(record):
    return {"id": record, "alias": "MT", "dimension": "weight", "basis": "net",
            "equipment": ["reefer"], "factor": "1000", "maximum": "24000",
            "line_kind": "manifest", "citation": "North pier notation circular 41"}


A_IDS = [f"rec-a-{i:03d}" for i in range(1, 41)]
B_IDS = [f"rec-b-{i:03d}" for i in range(1, 6)]


def packet(packet_id, records, source):
    return {"packet": packet_id, "source": source,
            "entries": [entry(record) for record in records]}


def build_scenario(work: Path):
    old_live = work / "old-live.sqlite3"
    new_live = work / "new-live.sqlite3"
    old_backup = work / "old-backup.db"
    target = work / "target-env.db"
    new_backup = work / "new-backup.db"
    bad_backup = work / "new-backup-missing-sources.db"

    old_app = Application(old_live, workflow.configure, workflow.ACTIONS)
    old_app.dispatch("stage-cargo-circular", packet("circular-a", A_IDS, "Old circular archive"))
    old_app.dispatch("publish-cargo-circular", {"packet": "circular-a", "expected_version": 0})

    new_app = Application(new_live, workflow.configure, workflow.ACTIONS)
    new_app.dispatch("stage-cargo-circular", packet("circular-a", A_IDS, "Old circular archive"))
    new_app.dispatch("publish-cargo-circular", {"packet": "circular-a", "expected_version": 0})
    new_app.dispatch("stage-cargo-circular", packet("circular-b", B_IDS, "Latest circular edition 42"))
    new_app.dispatch("publish-cargo-circular", {"packet": "circular-b", "expected_version": 1})

    snapshot.create(old_live, old_backup)
    snapshot.create(old_live, target)
    snapshot.create(new_live, new_backup)
    shutil.copyfile(new_backup, bad_backup)
    # The new backup keeps version 2 rows but loses packet B's source evidence.
    with sqlite3.connect(bad_backup) as db:
        db.execute("DELETE FROM packet_mutation WHERE packet='circular-b'")
        db.execute("DELETE FROM intake WHERE packet='circular-b'")
        db.commit()

    shift_ids = B_IDS + A_IDS[:35]  # the shift's original 40 numbers
    records_file = work / "shift-40.json"
    records_file.write_text(json.dumps(shift_ids), encoding="utf-8")
    return {"old_backup": old_backup, "target": target, "bad_backup": bad_backup,
            "records": records_file}


def run_cli(*args, expect_rc=0):
    proc = subprocess.run([sys.executable, "-m", "service", *map(str, args)],
                          cwd=ROOT, capture_output=True, text=True, timeout=120)
    if proc.returncode != expect_rc:
        raise SystemExit(f"CLI {args[0]} exited {proc.returncode}: {proc.stderr}")
    return json.loads(proc.stdout) if proc.stdout.strip() else None, proc


def head_version(path):
    with sqlite3.connect(f"file:{Path(path).resolve()}?mode=ro", uri=True) as db:
        return db.execute("SELECT MAX(version) FROM activation_event").fetchone()[0]


def main():
    work = Path(tempfile.mkdtemp(prefix="dr-recovery-"))
    print(f"workdir: {work}")
    paths = build_scenario(work)
    print("scenario ready: old=v1 complete sources; new=v2 with 5 sourceless B records\n")

    print("== 1) recovery-acceptance: 40 original numbers, true recoverable ratio ==")
    report, _ = run_cli("recovery-acceptance", paths["bad_backup"],
                        "--records", paths["records"])
    print(f"version={report['version']} sample={report['sample_size']} "
          f"recovered={report['recovered']} unrecoverable={report['unrecoverable']} "
          f"ratio={report['recovery_ratio']} full_recovery={report['full_recovery']} "
          f"decision={report['decision']}")
    print("deactivation scope:", report["deactivation_scope"]["records"])
    print("digest:", report["report_digest"], "\n")

    print("== 2) recovery-switchover: auto adjudication -> isolate, safe promotion ==")
    switched, _ = run_cli("recovery-switchover", "--backup", paths["bad_backup"],
                          "--target", paths["target"], "--fallback", paths["old_backup"],
                          "--records", paths["records"])
    readback = switched["readback"]
    print(f"promoted version={switched['version']} "
          f"decision={switched['adjudication']['decision']}")
    print(f"original-id readback: active={readback['active_recovered']} "
          f"deactivated={readback['deactivated']} unrecoverable={readback['unrecoverable']}")
    print("scope applied:", switched["deactivation_scope"]["applied"],
          "records:", switched["deactivation_scope"]["records"])
    print("old environment retained at:",
          switched["switchover"]["old_environment_retained_at"], "\n")

    print("== 3) recovery-readback: version / scope / basis from switched target ==")
    persisted, _ = run_cli("recovery-readback", paths["target"])
    print(f"version={persisted['version']} decision={persisted['decision']} "
          f"digest={persisted['report_digest'][:16]}...")
    for row in persisted["isolation_scope"]:
        print("  isolated:", row["version"], row["record"], row["packet"], row["reasons"])
    print()

    print("== 4) failed switchover against a missing backup keeps the target intact ==")
    _, failed = run_cli("recovery-switchover", "--backup", work / "missing.db",
                        "--target", paths["target"], expect_rc=2)
    error = json.loads(failed.stderr)["error"]
    print("structured error:", error["code"], "-", error["message"])
    print("target head version after failed run:", head_version(paths["target"]),
          "(2 = isolated switch environment still intact)")

    print("\nDR recovery walkthrough completed.")


if __name__ == "__main__":
    main()
