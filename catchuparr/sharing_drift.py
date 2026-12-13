"""Detect channels whose sources changed after the last Apply.

Connection sharing is authorized per channel for the exact set of sources that
was assigned when the configuration was applied. When Dispatcharr later
replaces those sources, for example because an M3U refresh recreated its
streams with new IDs, the channel keeps recording from a dedicated source but
no longer lets viewers attach to its recorder until the next Apply.

This module recognizes that case and keeps one admin notification in
Dispatcharr's notification inbox while it lasts, so the silent loss of sharing
becomes visible together with its remedy.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Iterable, Mapping
from typing import Any

NOTICE_KEY_PREFIX = "catchuparr-sharing-sources-changed"
NOTICE_STATE_KEY = "catchuparr:sharing:sources-changed-notice"
NOTICE_CLEAR = "clear"
MAX_LISTED_CHANNELS = 10


def sources_changed_channels(active: Mapping[str, Any] | None, control: Any) -> list[str]:
    """Return sharing channels whose applied source catalog no longer matches.

    Only channels whose committed authority belongs to the current
    configuration and control generation are reported: for them the source
    change is the only reason sharing is unavailable, and Apply restores it.
    """
    from .configuration import (
        SHARING_AUTHORITY_OUTBOX_NAME,
        _enabled_sharing_channels,
        _sharing_authority_outbox,
        _sharing_catalog_generation,
        active_configuration_generation,
        active_settings_path,
    )

    if not isinstance(active, dict) or control is None or getattr(control, "paused", False):
        return []
    enabled = sorted(_enabled_sharing_channels(active))
    if not enabled:
        return []
    path = active_settings_path()
    if not path.with_name(SHARING_AUTHORITY_OUTBOX_NAME).is_file():
        return []
    heads = {
        head.channel_uuid: head
        for head in _sharing_authority_outbox(path).committed_authority_heads()
    }
    config_generation = active_configuration_generation(active)
    changed = []
    for channel in enabled:
        head = heads.get(channel)
        if (
            head is None
            or head.configuration_generation != config_generation
            or head.control_generation != control.generation
        ):
            continue
        try:
            catalog_generation = _sharing_catalog_generation(channel)
        except Exception:
            # Without any usable source Apply cannot restore sharing either.
            continue
        if head.catalog_generation != catalog_generation:
            changed.append(channel)
    return changed


def notice_key(channels: Iterable[str]) -> str:
    """Identify one occurrence, so a dismissed notice does not hide a new one."""
    digest = hashlib.sha256("\n".join(sorted(channels)).encode("utf-8")).hexdigest()
    return f"{NOTICE_KEY_PREFIX}-{digest[:16]}"


def notice_message(names: list[str]) -> str:
    count = len(names)
    listed = ", ".join(names[:MAX_LISTED_CHANNELS])
    if count > MAX_LISTED_CHANNELS:
        listed += f" and {count - MAX_LISTED_CHANNELS} more"
    return (
        f"The sources of {count} channel{'' if count == 1 else 's'} changed after the last "
        f"Apply ({listed}), for example because an M3U refresh replaced their streams. "
        "These channels keep recording, but viewers cannot share their recorder "
        "connections. Run Apply in Catchuparr to restore connection sharing; Apply "
        "briefly restarts running recorders."
    )


def status_message(count: int) -> str:
    return (
        f"Connection sharing is off for {count} channel{'' if count == 1 else 's'} because "
        "their sources changed after the last Apply; run Apply to restore it."
    )


def channel_names(channels: Iterable[str]) -> dict[str, str]:
    channels = list(channels)
    try:
        from apps.channels.models import Channel

        return {
            str(uuid): name
            for uuid, name in Channel.objects.filter(uuid__in=channels).values_list("uuid", "name")
        }
    except Exception:
        return {}


def refresh_sources_changed_notice(
    redis: Any,
    active: Mapping[str, Any] | None,
    control: Any,
    stale_channels: Iterable[str] | None,
) -> list[str] | None:
    """Raise, keep or retire the inbox notice for changed sharing sources.

    ``stale_channels`` are the channels reconcile found without current
    sharing authority. Only those are inspected, so a healthy installation
    costs one Redis read per reconcile. Returns the changed channels, or
    ``None`` when the check could not run. Never raises.
    """
    try:
        stale = sorted(set(stale_channels or ()))
        changed = sources_changed_channels(active, control) if stale else []
        changed = [channel for channel in changed if channel in stale]
        state = _decode(redis.get(NOTICE_STATE_KEY)) if redis is not None else None
        if not changed:
            if state != NOTICE_CLEAR:
                # Also covers a Redis restart: the inbox outlives Redis state.
                _retire_notices(keep=None)
                if redis is not None:
                    redis.set(NOTICE_STATE_KEY, NOTICE_CLEAR)
            return changed
        key = notice_key(changed)
        if state != key:
            names_by_channel = channel_names(changed)
            names = sorted(names_by_channel.get(channel) or channel for channel in changed)
            created = _raise_notice(key, notice_message(names))
            _retire_notices(keep=key)
            if redis is not None:
                redis.set(NOTICE_STATE_KEY, key)
            if created:
                from .logging_utils import event

                event("sharing_sources_changed", logging.WARNING, count=len(changed))
        return changed
    except Exception:
        return None


def _raise_notice(key: str, message: str) -> bool:
    from core.models import SystemNotification

    notification, created = SystemNotification.objects.get_or_create(
        notification_key=key,
        defaults={
            "notification_type": "warning",
            "priority": "high",
            "title": "Catchuparr – connection sharing paused",
            "message": message,
            "action_data": {"action_url": "/plugins", "action_text": "Open Plugins"},
            "is_active": True,
            "admin_only": True,
        },
    )
    if not created and not notification.is_active:
        notification.is_active = True
        notification.save(update_fields=["is_active", "updated_at"])
        created = True
    if created:
        try:
            from core.utils import send_websocket_notification

            send_websocket_notification(notification)
        except Exception:
            pass
    return created


def _retire_notices(*, keep: str | None) -> None:
    from core.models import SystemNotification

    query = SystemNotification.objects.filter(
        notification_key__startswith=NOTICE_KEY_PREFIX, is_active=True,
    )
    if keep is not None:
        query = query.exclude(notification_key=keep)
    query.update(is_active=False)


def _decode(value: Any) -> Any:
    return value.decode("utf-8") if isinstance(value, bytes) else value
