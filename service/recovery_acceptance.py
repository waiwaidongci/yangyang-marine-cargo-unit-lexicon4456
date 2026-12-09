"""Compatibility entry point for recovery acceptance.

The implementation lives in :mod:`service.recovery`; this module re-exports
the public acceptance/switchover API so callers can import either name.
"""
from .recovery import (
    MAX_SAMPLE_SIZE,
    SHIFT_SAMPLE_SIZE,
    RecoveryError,
    accept_file,
    accept_recovery,
    adjudicate,
    draw_sample_ids,
    evaluate_connection,
    evaluate_path,
    finalize_report,
    readback_connection,
    readback_path,
    readback_recovery,
    readback_record,
    source_precheck,
    setup,
    switchover,
    switchover_recovery,
    verify_recovery,
)

__all__ = [
    "MAX_SAMPLE_SIZE", "SHIFT_SAMPLE_SIZE", "RecoveryError",
    "accept_file", "accept_recovery", "adjudicate", "draw_sample_ids",
    "evaluate_connection", "evaluate_path", "finalize_report",
    "readback_connection", "readback_path", "readback_recovery",
    "readback_record", "source_precheck", "setup", "switchover",
    "switchover_recovery", "verify_recovery",
]
