"""Scoped, sanitized logging controls for Catchuparr events."""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass

LOG_LEVELS = {"DEBUG": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING, "ERROR": logging.ERROR}
MAX_ERROR_CATEGORIES = 64
ERROR_WINDOW_SECONDS = 300.0

_EVENTS = frozenset({
    "configuration_applied",
    "configuration_activation_pending",
    "configuration_outcome_unknown",
    "configuration_recovery_required",
    "configuration_recovery_failed",
    "control_applied",
    "control_paused",
    "control_resumed",
    "recorder_disabled",
    "recorder_schedule_closed",
    "show_windows_planned",
    "recorder_stale_job",
    "recorder_worker_stopped",
    "recorder_cleanup_pending",
    "supervision_failed",
    "runtime_disabled",
    "route_install_failed",
    "schedule_install_failed",
    "xc_install_failed",
    "xc_uninstall_failed",
    "scheduler_disable_failed",
    "route_uninstall_failed",
    "control_state_invalid",
    "setting_invalid",
    "error_suppressed",
    "sharing_observation_failed",
    "sharing_projection_failed",
    "sharing_registration_failed",
    "sharing_binding_lost",
    "sharing_cleanup_pending",
    "sharing_recovery_failed",
    "sharing_recovery_stale",
    "sharing_attempt_cleanup_pending",
    "sharing_attempt_reconciled",
    "sharing_return_recovery_pending",
    "sharing_return_cleanup_pending",
    "sharing_return_media_unconfirmed",
    "sharing_return_binding_stale",
    "sync_handover_overlap_found",
    "sync_handover_fallback",
    "sync_handover_media_committed",
    "source_offset_trimmed",
    "return_tail_opened",
    "return_tail_joined",
    "return_tail_closed",
    "sharing_tail_cleanup_pending",
    "recorder_orphans_reaped",
    "sharing_authority_stale",
    "sharing_sources_changed",
    "recorder_reattach_requested",
    "recorder_reattach_started",
    "recorder_reattached",
    "recorder_reattach_failed",
})
_ERROR_CATEGORIES = frozenset({
    "configuration_recovery_failed",
    "show_windows_failed",
    "route_install_failed",
    "schedule_install_failed",
    "xc_install_failed",
    "xc_uninstall_failed",
    "scheduler_disable_failed",
    "route_uninstall_failed",
    "stats_hook_install_failed",
    "stats_hook_uninstall_failed",
    "control_state_invalid",
    "supervision_failed",
    "recorder_worker_stopped",
    "recorder_cleanup_pending",
    "borrowed_recorder_worker_stopped",
    "borrow_cleanup_pending",
    "sharing_attempt_cleanup_pending",
    "sharing_attempt_reconciled",
    "sharing_observation_failed",
    "sharing_projection_failed",
    "sharing_registration_failed",
    "sharing_binding_lost",
    "sharing_cleanup_pending",
    "sharing_recovery_failed",
    "sharing_recovery_stale",
    "sharing_return_recovery_pending",
    "sharing_return_cleanup_pending",
    "sharing_return_media_unconfirmed",
    "sharing_return_binding_stale",
    "sharing_tail_cleanup_pending",
    "sharing_authority_stale",
    "diagnostic_category_invalid",
})
_STATE_KEYS = frozenset({
    "generation", "config_generation", "control_generation", "channel_count",
    "source_policy_count", "queued", "paused", "enabled", "count", "level",
    "reason", "activation_pending", "outcome_unknown", "recovery_required", "seconds", "windows",
    "rank",
})
_SAFE_REASONS = frozenset({
    "version", "proxy_api", "cleanup_guard", "xc_hooks", "xc_uninstall", "log_level",
    "start_failed", "limits", "old_input_ended", "new_input_ended", "timeout",
    "archive_changed", "error",
})
_SAFE_ERROR_CALLSITES = frozenset({
    "show_windows_epg",
    "native_observation", "opening_projection", "opening_cleanup", "return_completion",
    "startup_recovery", "startup_admission", "return_recovery",
    "recorder_supervisor", "borrowed_worker", "borrowed_cleanup",
    "dedicated_worker", "attempt_reconciliation", "schedule_validation",
    "control_state_read", "reconcile_cleanup", "return_tail",
})
_SAFE_EXCEPTION_CLASSES = frozenset({
    "AttributeError", "ConnectionError", "IntegrityError", "KeyError",
    "LookupError", "OperationalError", "OSError", "PermissionError",
    "RuntimeError", "TimeoutError", "TypeError", "ValueError",
    "BorrowEpisodeRejected", "StaleSharingIntent",
})


@dataclass
class _ErrorWindow:
    started_at: float
    count: int = 0


_error_lock = threading.Lock()
_error_windows: dict[str, _ErrorWindow] = {}


def normalize_log_level(value: object) -> str:
    """Validate a setting without accepting arbitrary logger levels."""
    if not isinstance(value, str):
        raise ValueError("log_level must be DEBUG, INFO, WARNING, or ERROR")
    normalized = value.upper()
    if normalized not in LOG_LEVELS:
        raise ValueError("log_level must be DEBUG, INFO, WARNING, or ERROR")
    return normalized


def apply_log_level(value: object) -> str:
    """Set only the Catchuparr logger hierarchy; preserve Dispatcharr handlers."""
    try:
        level = normalize_log_level(value)
    except ValueError:
        level = "INFO"
        logging.getLogger("catchuparr").setLevel(LOG_LEVELS[level])
        event("setting_invalid", logging.WARNING, reason="log_level")
    logging.getLogger("catchuparr").setLevel(LOG_LEVELS[level])
    return level


def event(name: str, level: int = logging.INFO, **state: object) -> None:
    """Write a prefixed event using only fixed names and non-sensitive state."""
    if name not in _EVENTS:
        name = "runtime_disabled"
    safe_fields: list[str] = []
    for key, value in sorted(state.items()):
        if key not in _STATE_KEYS:
            continue
        if type(value) is bool:
            rendered = "true" if value else "false"
        elif type(value) is int and value >= 0:
            rendered = str(value)
        elif key == "level" and isinstance(value, str) and value in LOG_LEVELS:
            rendered = value
        elif key == "reason" and isinstance(value, str) and value in _SAFE_REASONS:
            rendered = value
        else:
            continue
        safe_fields.append(f"{key}={rendered}")
    suffix = " " + " ".join(safe_fields) if safe_fields else ""
    logging.getLogger("catchuparr").log(level, "[Catchuparr] %s%s", name, suffix)


def error(category: str, exception: BaseException | None = None, *, callsite: str | None = None) -> None:
    """Log an allowlisted cause and exception class without exception text."""
    if category not in _ERROR_CATEGORIES:
        category = "diagnostic_category_invalid"
    if callsite is None:
        safe_callsite = "unspecified"
    else:
        safe_callsite = callsite if callsite in _SAFE_ERROR_CALLSITES else "unknown"
    exception_class = "none"
    if exception is not None:
        name = type(exception).__name__
        exception_class = name if name in _SAFE_EXCEPTION_CLASSES else "Other"
    window_key = (
        category if safe_callsite == "unspecified" and exception_class == "none"
        else f"{category}|{safe_callsite}|{exception_class}"
    )
    now = time.monotonic()
    suppressed = 0
    log_initial = False
    with _error_lock:
        window = _error_windows.get(window_key)
        if window is None:
            if len(_error_windows) >= MAX_ERROR_CATEGORIES:
                oldest = min(_error_windows, key=lambda item: _error_windows[item].started_at)
                del _error_windows[oldest]
            _error_windows[window_key] = _ErrorWindow(now)
            log_initial = True
        elif now - window.started_at < ERROR_WINDOW_SECONDS:
            window.count += 1
        else:
            suppressed = window.count
            _error_windows[window_key] = _ErrorWindow(now)
            log_initial = True
    target = logging.getLogger("catchuparr")
    details = ""
    if safe_callsite != "unspecified":
        details += f" cause={safe_callsite}"
    if exception_class != "none":
        details += f" exception={exception_class}"
    if suppressed:
        target.error(
            "[Catchuparr] error_suppressed category=%s%s count=%d",
            category, details, suppressed,
        )
    if log_initial:
        target.error("[Catchuparr] %s%s", category, details)
