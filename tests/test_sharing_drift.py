import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from catchuparr import sharing_drift
from catchuparr.sharing_authority_outbox import (
    SharingAuthorityOutbox,
    SharingAuthorityPriorObservation,
    SharingAuthorityTarget,
)

CONFIG = "config-drift-synthetic"
CONTROL = 5
CHANNEL_A = "channel-a-synthetic"
CHANNEL_B = "channel-b-synthetic"


class FakeRedis:
    def __init__(self):
        self.values = {}
        self.hashes = {}

    def get(self, key):
        return self.values.get(key)

    def set(self, key, value, **_kwargs):
        self.values[key] = value
        return True


class FakeQuery:
    def __init__(self, store, filters=None, excluded=None):
        self.store = store
        self.filters = filters or {}
        self.excluded = excluded

    def _rows(self):
        prefix = self.filters.get("notification_key__startswith", "")
        return [
            row for row in self.store.rows.values()
            if row.notification_key.startswith(prefix)
            and ("is_active" not in self.filters or row.is_active == self.filters["is_active"])
            and row.notification_key != self.excluded
        ]

    def filter(self, **filters):
        return FakeQuery(self.store, {**self.filters, **filters}, self.excluded)

    def exclude(self, *, notification_key):
        return FakeQuery(self.store, self.filters, notification_key)

    def update(self, **values):
        rows = self._rows()
        for row in rows:
            for key, value in values.items():
                setattr(row, key, value)
        return len(rows)

    def get_or_create(self, *, notification_key, defaults):
        if notification_key in self.store.rows:
            return self.store.rows[notification_key], False
        row = types.SimpleNamespace(notification_key=notification_key, **defaults)
        row.save = lambda **_kwargs: None
        self.store.rows[notification_key] = row
        return row, True


class FakeNotifications:
    def __init__(self):
        self.rows = {}
        self.objects = FakeQuery(self)


class SharingDriftTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.active_path = Path(self.temp.name) / "active-drift-synthetic.json"
        from catchuparr.configuration import SHARING_AUTHORITY_OUTBOX_NAME

        self.outbox = SharingAuthorityOutbox(self.active_path.with_name(SHARING_AUTHORITY_OUTBOX_NAME))
        targets = (
            SharingAuthorityTarget(CHANNEL_A, CONFIG, CONTROL, "catalog-a-applied"),
            SharingAuthorityTarget(CHANNEL_B, CONFIG, CONTROL, "catalog-b-applied"),
        )
        event = self.outbox.stage("activation-drift-synthetic", targets)[0]
        self.assertTrue(self.outbox.commit_activation(event.activation_id))
        self.outbox.drain(
            FakeRedis(),
            read_prior=lambda *_args: SharingAuthorityPriorObservation("absent"),
            publish=lambda *_args: True,
            invalidate=lambda *_args: True,
        )
        self.active = {"connection_sharing": {
            CHANNEL_A: {"enabled": True}, CHANNEL_B: {"enabled": True},
        }}
        self.control = types.SimpleNamespace(paused=False, generation=CONTROL)
        self.catalog = {CHANNEL_A: "catalog-a-applied", CHANNEL_B: "catalog-b-applied"}
        self.notifications = FakeNotifications()
        self.pushed = []
        core = types.ModuleType("core")
        core.__path__ = []
        core_models = types.ModuleType("core.models")
        core_models.SystemNotification = self.notifications
        core_utils = types.ModuleType("core.utils")
        core_utils.send_websocket_notification = self.pushed.append
        self.patches = [
            patch.dict(sys.modules, {
                "core": core, "core.models": core_models, "core.utils": core_utils,
            }),
            patch("catchuparr.configuration.active_settings_path", return_value=self.active_path),
            patch("catchuparr.configuration.active_configuration_generation", return_value=CONFIG),
            patch(
                "catchuparr.configuration._sharing_catalog_generation",
                side_effect=lambda channel: self.catalog[channel],
            ),
            patch.object(
                sharing_drift, "channel_names",
                return_value={CHANNEL_A: "Synthetic Channel A", CHANNEL_B: "Synthetic Channel B"},
            ),
        ]
        for patcher in self.patches:
            patcher.start()

    def tearDown(self):
        for patcher in reversed(self.patches):
            patcher.stop()
        self.temp.cleanup()

    def active_notices(self):
        return [row for row in self.notifications.rows.values() if row.is_active]

    def test_reports_only_channels_whose_catalog_changed(self):
        self.catalog[CHANNEL_B] = "catalog-b-refreshed"
        self.assertEqual([CHANNEL_B], sharing_drift.sources_changed_channels(self.active, self.control))

    def test_ignores_other_generations_paused_control_and_unusable_sources(self):
        self.catalog[CHANNEL_A] = "catalog-a-refreshed"
        newer_control = types.SimpleNamespace(paused=False, generation=CONTROL + 1)
        self.assertEqual([], sharing_drift.sources_changed_channels(self.active, newer_control))
        paused = types.SimpleNamespace(paused=True, generation=CONTROL)
        self.assertEqual([], sharing_drift.sources_changed_channels(self.active, paused))

        def unavailable(channel):
            raise RuntimeError("no fully described sources")

        with patch("catchuparr.configuration._sharing_catalog_generation", side_effect=unavailable):
            self.assertEqual([], sharing_drift.sources_changed_channels(self.active, self.control))

    def test_notice_is_raised_once_and_retired_after_apply(self):
        redis = FakeRedis()
        self.catalog[CHANNEL_A] = "catalog-a-refreshed"
        with self.assertLogs("catchuparr", level="WARNING") as logs:
            changed = sharing_drift.refresh_sources_changed_notice(
                redis, self.active, self.control, {CHANNEL_A},
            )
        self.assertEqual([CHANNEL_A], changed)
        self.assertEqual(["[Catchuparr] sharing_sources_changed count=1"],
                         [record.getMessage() for record in logs.records])
        [notice] = self.active_notices()
        self.assertEqual("warning", notice.notification_type)
        self.assertTrue(notice.admin_only)
        self.assertIn("Synthetic Channel A", notice.message)
        self.assertIn("Run Apply", notice.message)
        self.assertEqual([notice], self.pushed)

        # Later reconciles keep the same notice without pushing it again.
        sharing_drift.refresh_sources_changed_notice(redis, self.active, self.control, {CHANNEL_A})
        self.assertEqual(1, len(self.notifications.rows))
        self.assertEqual(1, len(self.pushed))

        # Apply restored the authority: reconcile reports no stale channel.
        self.assertEqual([], sharing_drift.refresh_sources_changed_notice(
            redis, self.active, self.control, set(),
        ))
        self.assertEqual([], self.active_notices())
        self.assertEqual(sharing_drift.NOTICE_CLEAR, redis.values[sharing_drift.NOTICE_STATE_KEY])

    def test_a_new_change_replaces_the_notice_with_a_new_key(self):
        redis = FakeRedis()
        self.catalog[CHANNEL_A] = "catalog-a-refreshed"
        sharing_drift.refresh_sources_changed_notice(redis, self.active, self.control, {CHANNEL_A})
        self.catalog[CHANNEL_B] = "catalog-b-refreshed"
        sharing_drift.refresh_sources_changed_notice(
            redis, self.active, self.control, {CHANNEL_A, CHANNEL_B},
        )
        [notice] = self.active_notices()
        self.assertEqual(sharing_drift.notice_key([CHANNEL_A, CHANNEL_B]), notice.notification_key)
        self.assertIn("2 channels", notice.message)
        self.assertEqual(2, len(self.pushed))

    def test_stale_channels_without_source_change_raise_no_notice(self):
        redis = FakeRedis()
        self.assertEqual([], sharing_drift.refresh_sources_changed_notice(
            redis, self.active, self.control, {CHANNEL_A},
        ))
        self.assertEqual({}, self.notifications.rows)

    def test_a_notice_left_over_from_before_a_redis_restart_is_retired(self):
        self.notifications.objects.get_or_create(
            notification_key=sharing_drift.notice_key([CHANNEL_A]),
            defaults={"is_active": True},
        )
        sharing_drift.refresh_sources_changed_notice(FakeRedis(), self.active, self.control, set())
        self.assertEqual([], self.active_notices())

    def test_failures_never_reach_reconcile(self):
        class BrokenRedis:
            def get(self, _key):
                raise ConnectionError("synthetic outage")

        self.assertIsNone(sharing_drift.refresh_sources_changed_notice(
            BrokenRedis(), self.active, self.control, {CHANNEL_A},
        ))

    def test_message_lists_a_bounded_number_of_channels(self):
        names = [f"Synthetic Channel {number}" for number in range(12)]
        message = sharing_drift.notice_message(names)
        self.assertIn("12 channels", message)
        self.assertIn("and 2 more", message)
        self.assertNotIn("Synthetic Channel 11", message)


if __name__ == "__main__":
    unittest.main()
