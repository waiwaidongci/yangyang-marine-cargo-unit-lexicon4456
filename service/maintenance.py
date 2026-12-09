"""Register and execute backup and recovery-acceptance commands."""
import argparse
import json
import sqlite3
from pathlib import Path

from .codec import encode
from .errors import ServiceError
from . import recovery
from .snapshot import create
from .snapshot_report import inspect


def digest_arg(value):
    normalized = value.lower()
    if len(normalized) != 64 or any(character not in '0123456789abcdef' for character in normalized):
        raise argparse.ArgumentTypeError('Use a full 64-character SHA-256 digest')
    return normalized


# Canonical command name -> all names (including aliases) accepted on the CLI.
COMMAND_ALIASES = {
    'snapshot': ('snapshot',),
    'inspect-snapshot': ('inspect-snapshot',),
    'recovery-acceptance': (
        'recovery-acceptance', 'accept-recovery', 'verify-recovery', 'check-recovery',
        'accept-snapshot', 'verify-snapshot', 'recovery-check', 'recovery-verify',
        'dr-acceptance'),
    'recovery-switchover': (
        'recovery-switchover', 'recovery-cutover', 'dr-switchover',
        'switchover-recovery', 'dr-failover', 'recovery-failover'),
    'recovery-readback': (
        'recovery-readback', 'readback-recovery', 'recovery-status', 'recovery-read',
        'readback'),
}
ALIAS_TO_CANONICAL = {alias: canonical
                      for canonical, aliases in COMMAND_ALIASES.items() for alias in aliases}
COMMAND_NAMES = tuple(ALIAS_TO_CANONICAL)


def is_maintenance_command(name):
    return name in ALIAS_TO_CANONICAL


def load_record_ids(value):
    """Load the shift's original record-number list from a JSON file or inline JSON."""
    if value is None:
        return None
    text = value
    path = Path(value)
    try:
        if path.is_file():
            text = path.read_text(encoding='utf-8')
    except OSError as exc:
        raise ServiceError(422, 'invalid_record_list', f'Cannot read records file: {exc}') from exc
    try:
        parsed = json.loads(text)
    except ValueError as exc:
        raise ServiceError(422, 'invalid_record_list',
                           'records must be a JSON array of record identifiers') from exc
    if not isinstance(parsed, list) or not parsed or not all(isinstance(item, str) for item in parsed):
        raise ServiceError(422, 'invalid_record_list',
                           'records must be a non-empty JSON array of record identifiers')
    return parsed


def write_report_file(path, report):
    with open(path, 'w', encoding='utf-8') as stream:
        stream.write(encode(report) + '\n')


def accept_recovery_command(args):
    records = load_record_ids(args.records)
    report = recovery.accept_file(
        args.backup, expected_digest=args.sha256, version=args.version,
        sample_size=args.sample_size, record_ids=records)
    if args.report:
        write_report_file(args.report, report)
    return report


def switchover_command(args):
    records = load_record_ids(args.records)
    return recovery.switchover(
        backup=args.backup, target=args.target, fallback=args.fallback,
        decision=args.decision, sample_size=args.sample_size, record_ids=records,
        max_missing_ratio=args.max_missing_ratio, dry_run=args.dry_run,
        expected_digest=args.sha256, report_path=args.report)


def readback_command(args):
    return recovery.readback_path(args.database)


# Convenience aliases for callers that invoke handlers directly.
accept_recovery = accept_recovery_command
run_recovery_switchover = switchover_command
readback_recovery = readback_command


def register(commands):
    backup = commands.add_parser('snapshot', help='Write a consistent SQLite backup to a new file')
    backup.add_argument('target', help='New snapshot file within an existing directory')
    verify = commands.add_parser('inspect-snapshot', help='Verify a backup and report table row counts')
    verify.add_argument('file', help='Path to a standalone snapshot')
    verify.add_argument('--sha256', type=digest_arg, help='Expected SHA-256')
    verify.add_argument('--recovery', action='store_true',
                        help='Also run the 40-record source-chain recovery acceptance')

    acceptance = commands.add_parser(
        'recovery-acceptance', aliases=list(COMMAND_ALIASES['recovery-acceptance'][1:]),
        help='Sample 40 published records and verify source-chain recoverability')
    acceptance.add_argument('backup', help='Standalone backup file to accept')
    acceptance.add_argument('--version', type=int, default=None,
                           help='Publication version to audit (default: the head version)')
    acceptance.add_argument('--sample-size', type=int, default=recovery.SHIFT_SAMPLE_SIZE,
                           help='Number of records to sample per shift (default 40)')
    acceptance.add_argument('--records', help='JSON file (or inline JSON) with the original record ids')
    acceptance.add_argument('--sha256', type=digest_arg, help='Expected backup SHA-256')
    acceptance.add_argument('--report', help='Write the deterministic acceptance JSON to this file')

    switch = commands.add_parser(
        'recovery-switchover', aliases=list(COMMAND_ALIASES['recovery-switchover'][1:]),
        help='Accept a candidate backup, adjudicate isolate vs rollback, and switch safely')
    switch.add_argument('--backup', required=True, help='Candidate new backup containing the latest version')
    switch.add_argument('--target', required=True,
                        help='Environment database path to switch; the old file is kept until promotion')
    switch.add_argument('--fallback', default=None,
                        help='Known-good older backup/environment with complete sources')
    switch.add_argument('--decision', choices=recovery.DECISIONS, default='auto',
                         help='Adjudication policy (default: auto)')
    switch.add_argument('--sample-size', type=int, default=recovery.SHIFT_SAMPLE_SIZE)
    switch.add_argument('--records', help='JSON file (or inline JSON) with the original record ids')
    switch.add_argument('--max-missing-ratio', type=float, default=0.5,
                         help='Missing-source ratio at which auto adjudication rolls back')
    switch.add_argument('--dry-run', action='store_true',
                         help='Report the adjudication and scope without staging or promoting')
    switch.add_argument('--sha256', type=digest_arg, help='Expected candidate backup SHA-256')
    switch.add_argument('--report', help='Write the switchover readback JSON to this file')

    readback = commands.add_parser(
        'recovery-readback', aliases=list(COMMAND_ALIASES['recovery-readback'][1:]),
        help='Read back the switched version, deactivation scope and acceptance basis')
    readback.add_argument('database', help='Switched environment database')


def execute(args):
    command = ALIAS_TO_CANONICAL.get(args.command, args.command)
    try:
        if command == 'snapshot':
            return inspect(create(args.db, args.target))
        if command == 'inspect-snapshot':
            return inspect(args.file, expected_digest=args.sha256,
                           recovery_check=getattr(args, 'recovery', False))
        if command == 'recovery-acceptance':
            return accept_recovery_command(args)
        if command == 'recovery-switchover':
            return switchover_command(args)
        if command == 'recovery-readback':
            return readback_command(args)
    except FileExistsError as exc:
        raise ServiceError(409, 'snapshot_exists', str(exc)) from exc
    except ServiceError:
        raise
    except (OSError, ValueError, sqlite3.Error) as exc:
        raise ServiceError(422, 'snapshot_unavailable', str(exc)) from exc
    raise ValueError('Unknown maintenance command')
