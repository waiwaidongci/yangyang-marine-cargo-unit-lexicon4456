"""Recovery acceptance, adjudication and safe switchover contracts.

These tests exercise the disaster-recovery story: a shift samples 40 published
records by original number, a backup that contains the newest version but has
lost source chains must not be reported as full recovery, the service adjudicates
targeted isolation instead of a whole-version rollback, the switched environment
reads back version / deactivation scope / basis, failed switchovers keep the old
environment, reruns are deterministic, and the 200k-row precheck stays fast.
"""
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service import recovery, snapshot
from service.application import Application
from service.codec import encode
from service.domain import workflow

ROOT = Path(__file__).resolve().parents[1]


def cargo_entry(record, *, citation="North pier notation circular 41", maximum="24000"):
    return {"id": record, "alias": "MT", "dimension": "weight", "basis": "net",
            "equipment": ["reefer"], "factor": "1000", "maximum": maximum,
            "line_kind": "manifest", "citation": citation}


def packet(packet_id, records, *, source="Circular source archive"):
    return {"packet": packet_id, "source": source,
            "entries": [cargo_entry(record) for record in records]}


def build_database(path, packets):
    app = Application(path, workflow.configure, workflow.ACTIONS)
    head = 0
    for index, data in enumerate(packets):
        app.dispatch("stage-cargo-circular", data)
        published, _ = app.dispatch("publish-cargo-circular",
                                     {"packet": data["packet"], "expected_version": head})
        head = published["version"]
    return app


def a_ids(count=40):
    return [f"rec-a-{i:03d}" for i in range(1, count + 1)]


def b_ids(count=5):
    return [f"rec-b-{i:03d}" for i in range(1, count + 1)]


def corrupt_sources(backup_path, packet_ids):
    """Simulate a backup whose published rows survive but source evidence is gone."""
    import sqlite3
    with sqlite3.connect(backup_path) as db:
        for packet_id in packet_ids:
            db.execute("DELETE FROM packet_mutation WHERE packet=?", (packet_id,))
            db.execute("DELETE FROM intake WHERE packet=?", (packet_id,))
        db.commit()


class RecoveryStoryTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.old_live = self.dir / "old-live.sqlite3"
        self.new_live = self.dir / "new-live.sqlite3"
        self.old_backup = self.dir / "old-backup.db"
        self.new_backup = self.dir / "new-backup.db"
        self.bad_backup = self.dir / "new-backup-missing-sources.db"
        self.target = self.dir / "target-env.db"

        # Old environment: complete sources, head version 1 (packet A only).
        build_database(self.old_live, [packet("circular-a", a_ids())])
        snapshot.create(self.old_live, self.old_backup)
        snapshot.create(self.old_live, self.target)

        # New environment: version 2 adds packet B (the newest release).
        build_database(self.new_live, [
            packet("circular-a", a_ids()),
            packet("circular-b", b_ids(), source="Latest circular edition"),
        ])
        snapshot.create(self.new_live, self.new_backup)
        shutil.copyfile(self.new_backup, self.bad_backup)
        # The new backup keeps version 2 rows but loses packet B's sources.
        corrupt_sources(self.bad_backup, ["circular-b"])

    def cli(self, *command):
        return subprocess.run([sys.executable, "-m", "service", *map(str, command)],
                             check=False, capture_output=True, text=True, cwd=ROOT, timeout=60)

    # -- acceptance report -------------------------------------------------

    def test_healthy_backup_passes_full_recovery_with_40_sample(self):
        report = recovery.accept_file(self.old_backup)
        self.assertEqual(report["version"], 1)
        self.assertEqual(report["sample_size"], 40)
        self.assertEqual(report["requested_sample_size"], 40)
        self.assertEqual(report["recovered"], 40)
        self.assertEqual(report["unrecoverable"], 0)
        self.assertEqual(report["recovery_ratio"], 1.0)
        self.assertTrue(report["full_recovery"])
        self.assertTrue(report["accepted"])
        self.assertEqual(report["adjudication"]["decision"], "accept")
        self.assertEqual([item["record"] for item in report["sampled"]], a_ids())
        for item in report["sampled"]:
            self.assertEqual(item["status"], "recovered")
            self.assertTrue(item["checks"]["source_packet"])
            self.assertIsNotNone(item["basis"]["packet_digest"])
            self.assertEqual(item["basis"]["citation"],
                             "North pier notation circular 41")

    def test_missing_sources_are_not_counted_as_full_recovery(self):
        query_ids = b_ids() + a_ids()[:35]  # the shift's original 40 numbers
        report = recovery.accept_file(self.bad_backup, record_ids=query_ids)
        self.assertEqual(report["version"], 2)
        self.assertEqual(report["sample_size"], 40)
        self.assertFalse(report["full_recovery"])
        self.assertFalse(report["accepted"])
        self.assertEqual(report["recovered"], 35)
        self.assertEqual(report["unrecoverable"], 5)
        self.assertEqual(report["recovery_ratio"], 0.875)
        self.assertEqual(report["recoverable_ratio"], 0.875)
        # Full-scope precheck enumerates all five sourceless B records.
        self.assertEqual(report["precheck"]["total"], 45)
        self.assertEqual(report["precheck"]["missing_source"], 5)
        scope = report["deactivation_scope"]
        self.assertEqual(scope["count"], 5)
        self.assertEqual(scope["records"], sorted(b_ids()))
        self.assertEqual(scope["packets"], ["circular-b"])
        self.assertIn("missing_source_packet", report["reason_counts"])
        self.assertIn("missing_source_mutation", report["reason_counts"])
        for item in report["missing_source_records"]:
            self.assertIn("missing_source_packet", item["reasons"])
            self.assertIsNone(item["basis"]["source"])
            self.assertEqual(item["basis"]["packet"], "circular-b")
        # Auto adjudication for a small, enumerable defect scope is isolation.
        self.assertEqual(report["decision"], "isolate")
        self.assertEqual(report["adjudication"]["fallback_version"], None)
        self.assertIn("version", report["basis"])
        self.assertEqual(len(report["basis"]["sampled_evidence"]), 40)

    def test_default_systematic_sample_is_deterministic_and_hits_new_scope(self):
        first = recovery.accept_file(self.bad_backup)
        second = recovery.accept_file(self.bad_backup)
        self.assertEqual(first["report_digest"], second["report_digest"])
        # 45 records -> systematic 40 draw includes four of the five B rows.
        sampled = [item["record"] for item in first["sampled"]]
        self.assertEqual(len(sampled), 40)
        self.assertEqual(sampled, [item["record"] for item in second["sampled"]])
        bad_in_sample = [r for r in sampled if r.startswith("rec-b-")]
        self.assertEqual(bad_in_sample, ["rec-b-001", "rec-b-002", "rec-b-003", "rec-b-004"])
        self.assertEqual(first["unrecoverable"], 4)

    def test_acceptance_report_is_rerun_identical_ignoring_timing(self):
        def stable(report):
            return {k: v for k, v in report.items() if k != "report_digest"}
        first = recovery.accept_file(self.bad_backup)
        second = recovery.accept_file(self.bad_backup)
        self.assertEqual(first["report_digest"], second["report_digest"])
        a = encode(stable(first))
        b = encode(stable(second))
        # Timing measurement is the only allowed runtime difference.
        import json as _json
        da, db_ = _json.loads(a), _json.loads(b)
        da["precheck"].pop("elapsed_seconds", None)
        db_["precheck"].pop("elapsed_seconds", None)
        self.assertEqual(da, db_)

    # -- switchover adjudication and execution -----------------------------

    def test_switchover_isolates_missing_scope_and_reads_back_version_and_basis(self):
        result = recovery.switchover(backup=self.bad_backup, target=self.target,
                                     fallback=self.old_backup)
        self.assertTrue(result["switchover"]["promoted"])
        self.assertTrue(result["switchover"]["applied"])
        self.assertEqual(result["adjudication"]["decision"], "isolate")
        self.assertEqual(result["promoted_version"], 2)
        self.assertEqual(result["version"], 2)  # read-back version

        scope = result["deactivation_scope"]
        self.assertTrue(scope["applied"])
        self.assertEqual(scope["records"], sorted(b_ids()))
        self.assertEqual(scope["count"], 5)

        # The original 40-number query is re-read by original id after cutover.
        readback = result["readback"]
        self.assertEqual(readback["query_by"], "original_record_id")
        self.assertEqual(len(readback["record_ids"]), 40)
        self.assertEqual(readback["deactivated"], 4)  # sampled B rows
        self.assertEqual(readback["active_recovered"], 36)
        self.assertEqual(readback["unrecoverable"], 0)
        statuses = {item["record"]: item["post_switch_status"] for item in readback["items"]}
        for rid in ("rec-b-001", "rec-b-002", "rec-b-003", "rec-b-004"):
            self.assertEqual(statuses[rid], "deactivated")
        for rid in a_ids():
            if rid in statuses:
                self.assertEqual(statuses[rid], "active_recovered")

        # Persisted readback from the promoted target carries version/scope/basis.
        persisted = recovery.readback_path(self.target)
        self.assertEqual(persisted["version"], 2)
        self.assertEqual(persisted["decision"], "isolate")
        self.assertEqual({row["record"] for row in persisted["isolation_scope"]}, set(b_ids()))
        self.assertIsNotNone(persisted["basis"])
        self.assertEqual(persisted["report_digest"], result["report_digest"])

        # The old environment is retained as a hard-linked pre-switch artifact.
        retained = Path(result["switchover"]["old_environment_retained_at"])
        self.assertTrue(retained.exists())
        with recovery.connect_readonly(retained) as old_env:
            self.assertEqual(recovery.head_version(old_env), 1)

    def test_isolated_records_are_not_usable_as_signing_basis(self):
        recovery.switchover(backup=self.bad_backup, target=self.target,
                            fallback=self.old_backup)
        app = Application(self.target, workflow.configure, workflow.ACTIONS)
        answer, _ = app.dispatch("interpret-cargo-quantity", {
            "quantity": "２，５ ＭＴ", "decimal_mark": ",", "dimension": "weight",
            "basis": "net", "equipment": "reefer"})
        self.assertEqual(answer["version"], 2)
        match_ids = set(answer["match_ids"])
        self.assertEqual(match_ids, set(a_ids()))
        self.assertFalse(match_ids & set(b_ids()))

        ledger, _ = app.dispatch("recovery-isolation-ledger", {})
        self.assertEqual(ledger["version"], 2)
        self.assertEqual({row["record"] for row in ledger["isolation_scope"]}, set(b_ids()))
        check, _ = app.dispatch("shift-recovery-acceptance", {"sample_size": 40})
        self.assertEqual(check["version"], 2)
        self.assertEqual(check["adjudication"]["decision"], "isolate")

    def test_failed_switchover_keeps_old_environment_and_leaves_no_staging(self):
        target2 = self.dir / "target-fail.db"
        snapshot.create(self.old_live, target2)
        before = target2.stat().st_size
        with self.assertRaises(recovery.RecoveryError):
            recovery.switchover(backup=self.dir / "does-not-exist.db", target=target2)
        self.assertTrue(target2.exists())
        self.assertEqual(target2.stat().st_size, before)
        with recovery.connect_readonly(target2) as db:
            self.assertEqual(recovery.head_version(db), 1)
        self.assertEqual(list(self.dir.glob(".switch-*")), [])

        # Ruling rollback without a verified fallback aborts before promotion.
        with self.assertRaises(recovery.RecoveryError) as caught:
            recovery.switchover(backup=self.bad_backup, target=target2, decision="rollback")
        self.assertEqual(caught.exception.code, "rollback_fallback_missing")
        with recovery.connect_readonly(target2) as db:
            self.assertEqual(recovery.head_version(db), 1)
        self.assertEqual(list(self.dir.glob(".switch-*")), [])

    def test_rerun_switchover_is_consistent_and_keeps_scope(self):
        first = recovery.switchover(backup=self.bad_backup, target=self.target,
                                   fallback=self.old_backup)
        second = recovery.switchover(backup=self.bad_backup, target=self.target,
                                     fallback=self.old_backup)
        self.assertEqual(first["report_digest"], second["report_digest"])
        self.assertEqual(second["adjudication"]["decision"], "isolate")
        self.assertEqual(second["deactivation_scope"]["records"], sorted(b_ids()))
        persisted = recovery.readback_path(self.target)
        self.assertEqual(len(persisted["isolation_scope"]), 5)
        self.assertEqual(persisted["report_digest"], first["report_digest"])

    def test_version_wide_loss_adjudicates_full_rollback_to_complete_old_backup(self):
        catastrophic = self.dir / "catastrophic.db"
        shutil.copyfile(self.new_backup, catastrophic)
        corrupt_sources(catastrophic, ["circular-a", "circular-b"])
        rollback_target = self.dir / "rollback-target.db"
        snapshot.create(self.old_live, rollback_target)
        result = recovery.switchover(backup=catastrophic, target=rollback_target,
                                     fallback=self.old_backup)
        self.assertEqual(result["adjudication"]["decision"], "rollback")
        self.assertEqual(result["promoted_version"], 1)
        self.assertEqual(result["version"], 1)
        scope = result["deactivation_scope"]
        self.assertEqual(scope["decision"], "rollback")
        self.assertEqual(scope["lost_count"], 5)  # packet B records absent from old version
        self.assertEqual(scope["lost_records"], sorted(b_ids()))
        persisted = recovery.readback_path(rollback_target)
        self.assertEqual(persisted["version"], 1)
        self.assertEqual(persisted["decision"], "rollback")
        self.assertEqual(persisted["isolation_scope"], [])

    def test_dry_run_reports_plan_without_changing_target(self):
        target3 = self.dir / "dry-target.db"
        snapshot.create(self.old_live, target3)
        result = recovery.switchover(backup=self.bad_backup, target=target3,
                                     fallback=self.old_backup, dry_run=True)
        self.assertFalse(result["switchover"]["applied"])
        self.assertFalse(result["switchover"]["promoted"])
        self.assertEqual(result["adjudication"]["decision"], "isolate")
        with recovery.connect_readonly(target3) as db:
            self.assertEqual(recovery.head_version(db), 1)

    # -- CLI surface --------------------------------------------------------

    def test_cli_acceptance_json_and_alias(self):
        records_file = self.dir / "original-ids.json"
        records_file.write_text(encode(b_ids() + a_ids()[:35]), encoding="utf-8")
        result = self.cli("--db", self.dir / "unused.db", "recovery-acceptance",
                          self.bad_backup, "--records", records_file)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["sample_size"], 40)
        self.assertEqual(report["unrecoverable"], 5)
        self.assertEqual(report["adjudication"]["decision"], "isolate")

        alias = self.cli("accept-recovery", self.old_backup)
        self.assertEqual(alias.returncode, 0, alias.stderr)
        self.assertEqual(json.loads(alias.stdout)["decision"], "accept")

    def test_cli_switchover_and_readback_commands(self):
        target = self.dir / "cli-target.db"
        snapshot.create(self.old_live, target)
        records_file = self.dir / "shift-ids.json"
        records_file.write_text(encode(b_ids() + a_ids()[:35]), encoding="utf-8")
        switched = self.cli("recovery-switchover", "--backup", self.bad_backup,
                            "--target", target, "--fallback", self.old_backup,
                            "--records", records_file)
        self.assertEqual(switched.returncode, 0, switched.stderr)
        result = json.loads(switched.stdout)
        self.assertEqual(result["version"], 2)
        self.assertEqual(result["adjudication"]["decision"], "isolate")
        self.assertEqual(result["deactivation_scope"]["count"], 5)

        readback = self.cli("recovery-readback", target)
        self.assertEqual(readback.returncode, 0, readback.stderr)
        persisted = json.loads(readback.stdout)
        self.assertEqual(persisted["version"], 2)
        self.assertEqual(persisted["decision"], "isolate")
        self.assertEqual(len(persisted["isolation_scope"]), 5)

        failed = self.cli("recovery-switchover", "--backup", self.dir / "nope.db",
                          "--target", target)
        self.assertEqual(failed.returncode, 2)
        error = json.loads(failed.stderr)["error"]
        self.assertEqual(error["code"], "backup_not_a_file")
        # The already-switched target is still readable and untouched by the failed run.
        self.assertEqual(recovery.readback_path(target)["version"], 2)

    def test_cli_digest_mismatch_is_structured(self):
        result = self.cli("recovery-acceptance", self.old_backup,
                          "--sha256", "9" * 64)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stderr)["error"]["code"],
                         "snapshot_digest_mismatch")

    def test_inspect_snapshot_can_embed_recovery_acceptance(self):
        plain = self.cli("inspect-snapshot", self.old_backup)
        self.assertEqual(plain.returncode, 0, plain.stderr)
        self.assertNotIn("recovery", json.loads(plain.stdout))
        extended = self.cli("inspect-snapshot", self.old_backup, "--recovery")
        self.assertEqual(extended.returncode, 0, extended.stderr)
        report = json.loads(extended.stdout)["recovery"]
        self.assertEqual(report["sample_size"], 40)
        self.assertEqual(report["decision"], "accept")
        # The original inspector contract is preserved alongside the block.
        self.assertTrue(json.loads(extended.stdout)["valid"])

    def test_service_action_can_accept_a_backup_path(self):
        app = Application(self.dir / "action-host.db", workflow.configure, workflow.ACTIONS)
        query_ids = b_ids() + a_ids()[:35]
        report, replayed = app.dispatch("shift-recovery-acceptance",
                                        {"backup": str(self.bad_backup), "records": query_ids})
        self.assertFalse(replayed)
        self.assertEqual(report["version"], 2)
        self.assertEqual(report["unrecoverable"], 5)
        self.assertEqual(report["decision"], "isolate")
        ledger, _ = app.dispatch("recovery-isolation-ledger", {})
        self.assertEqual(ledger["decision"], None)  # host db has no switchover ledger

    # -- performance --------------------------------------------------------

    def test_200k_precheck_completes_within_two_seconds(self):
        big = self.dir / "bulk-200k.db"
        app = Application(big, workflow.configure, workflow.ACTIONS)
        total = 200_000
        payload = encode(cargo_entry("bulk-row"))
        with app.storage.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO intake(packet,source,digest,accepted,rejected) "
                       "VALUES('bulk-packet','Bulk archive',?,?,0)",
                       ("d" * 64, total))
            db.execute("INSERT INTO activation_event(version,parent,packet,restored,reason) "
                       "VALUES(1,NULL,'bulk-packet',NULL,'perf')")
            db.executemany(
                "INSERT INTO packet_mutation(packet,position,record,operation,payload) "
                "VALUES('bulk-packet',?,?, 'put',?)",
                ((i, f"bulk-{i:07d}", payload) for i in range(1, total + 1)))
            db.executemany(
                "INSERT INTO published_record(version,record,packet,origin,payload) "
                "VALUES(1,?, 'bulk-packet',1,?)",
                ((f"bulk-{i:07d}", payload) for i in range(1, total + 1)))
            db.commit()
        with app.storage.connection() as db:
            started = time.perf_counter()
            report = recovery.evaluate_connection(db, version=1, sample_size=40)
            elapsed = time.perf_counter() - started
        self.assertEqual(report["precheck"]["total"], total)
        self.assertEqual(report["precheck"]["missing_source"], 0)
        self.assertEqual(report["sample_size"], 40)
        self.assertLess(elapsed, 2.0, f"200k precheck took {elapsed:.3f}s")
        self.assertLess(report["precheck"]["elapsed_seconds"], 2.0)


if __name__ == "__main__":
    unittest.main()
