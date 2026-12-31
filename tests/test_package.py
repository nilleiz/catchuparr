import json
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from zipfile import ZipFile

from catchuparr.plugin import Plugin
from scripts.build_plugin import REQUIRED_MODULES, build


class PackageTest(unittest.TestCase):
    def test_dispatcharr_zip_layout(self):
        archive_path = build()
        with ZipFile(archive_path) as archive:
            names = archive.namelist()
            self.assertIn("catchuparr/plugin.py", names)
            self.assertIn("catchuparr/action_messages.py", names)
            self.assertIn("catchuparr/plugin.json", names)
            self.assertIn("catchuparr/logo.png", names)
            for module in REQUIRED_MODULES:
                self.assertIn(f"catchuparr/{module}", names)
            self.assertFalse(any("__pycache__" in name for name in names))
            manifest = json.loads(archive.read("catchuparr/plugin.json"))
            self.assertEqual(manifest["name"], "Catchuparr")
            self.assertEqual(manifest["version"], "0.10.0")
            self.assertEqual(Plugin.version, manifest["version"])
            self.assertEqual(Path(archive_path).name, "catchuparr-0.10.0.zip")
            self.assertEqual(
                archive.read("catchuparr/logo.png"),
                Path("docs/assets/catchuparr-icon-256.png").read_bytes(),
            )
            field_ids = [field["id"] for field in manifest["fields"]]
            self.assertIn("filter_config", field_ids)
            self.assertNotIn("connection_sharing_config", field_ids)
            self.assertTrue({
                "connection_sharing_enabled", "synchronize_before_switch", "live_stability_seconds",
                "last_viewer_return_seconds", "min_switch_interval_seconds",
            } <= set(field_ids))
            self.assertIn("recording_enabled", field_ids)
            self.assertIn("log_level", field_ids)
            self.assertIn("public_base_url", field_ids)
            self.assertNotIn("channel_uuids", field_ids)
            self.assertNotIn("source_rules", field_ids)
            action_ids = [action["id"] for action in manifest["actions"]]
            self.assertNotIn("apply_recorder_control", action_ids)
            self.assertTrue({"pause_recorders", "resume_recorders"} <= set(action_ids))
            token_action = next(
                action for action in manifest["actions"]
                if action["id"] == "create_access_token"
            )
            self.assertIn("M3U/XMLTV", token_action["label"])
        self.assertTrue(Path(archive_path).is_file())

    def test_actions_that_change_recording_ask_for_confirmation(self):
        manifest = json.loads(Path("catchuparr/plugin.json").read_text())
        actions = {action["id"]: action for action in manifest["actions"]}
        confirmed = {action_id for action_id, action in actions.items() if action.get("confirm")}
        self.assertEqual(
            {"apply_configuration", "pause_recorders", "resume_recorders",
             "reattach_recorders", "reconcile"},
            confirmed,
        )
        for action_id in confirmed:
            confirm = actions[action_id]["confirm"]
            self.assertTrue(confirm["required"])
            self.assertTrue(confirm["title"].endswith("?"))
            self.assertTrue(confirm["message"])
        # Mantine theme colors: blue views, teal configuration, orange recorder
        # interventions, red/green pause/resume, violet credentials.
        colors = {action_id: (action["button_variant"], action["button_color"])
                  for action_id, action in actions.items()}
        self.assertEqual({
            "current_recordings": ("light", "blue"),
            "today_schedule": ("light", "blue"),
            "today_shows": ("light", "blue"),
            "status": ("light", "blue"),
            "validate_configuration": ("light", "teal"),
            "apply_configuration": ("filled", "teal"),
            "reconcile": ("light", "orange"),
            "reattach_recorders": ("light", "orange"),
            "pause_recorders": ("filled", "red"),
            "resume_recorders": ("filled", "green"),
            "create_access_token": ("light", "violet"),
        }, colors)

    def test_runtime_modules_import_from_built_zip(self):
        archive_path = build()
        import_check = textwrap.dedent(
            """
            import importlib
            import sys
            import types

            archive = sys.argv[1]
            sys.path.insert(0, archive)
            celery = types.ModuleType("celery")
            celery.shared_task = lambda *, name: lambda function: function
            sys.modules["celery"] = celery

            modules = (
                "catchuparr.plugin",
                "catchuparr.compatibility",
                "catchuparr.configuration",
                "catchuparr.source_rules",
                "catchuparr.schedule",
                "catchuparr.recorder_control",
                "catchuparr.logging_utils",
                "catchuparr.recorder_proxy",
                "catchuparr.runtime",
                "catchuparr.sharing_authority_outbox",
                "catchuparr.sharing_coordinator",
                "catchuparr.sharing_episode",
                "catchuparr.sharing_persistence",
                "catchuparr.sharing_planner",
                "catchuparr.sharing_runtime",
                "catchuparr.stats",
                "catchuparr.tasks",
                "catchuparr.views",
                "catchuparr.security",
                "catchuparr.native_output_security",
                "catchuparr.native_output",
                "catchuparr.http",
                "catchuparr.ts_http",
                "catchuparr.xc_runtime",
                "catchuparr.adapters.m3u",
                "catchuparr.adapters.recorder_proxy",
                "catchuparr.adapters.sharing_borrow_route",
                "catchuparr.adapters.sharing_native",
                "catchuparr.adapters.sharing_reader",
                "catchuparr.adapters.xc",
                "catchuparr.engine.admission",
                "catchuparr.engine.handover",
                "catchuparr.engine.leases",
                "catchuparr.engine.playlist",
                "catchuparr.engine.recorder",
                "catchuparr.engine.store",
            )
            for name in modules:
                module = importlib.import_module(name)
                if not module.__file__.startswith(archive + "/"):
                    raise AssertionError(f"{name} did not load from the plugin ZIP")
            """
        )
        with tempfile.TemporaryDirectory() as cwd:
            subprocess.run(
                [sys.executable, "-c", import_check, str(archive_path)],
                check=True,
                cwd=cwd,
                capture_output=True,
                text=True,
            )
