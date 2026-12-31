import json
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from catchuparr.engine.store import ArchiveStore
from catchuparr.output_profile import (
    OutputProfileStream,
    _LayoutSplitter,
    resolve_output_profile,
)
from catchuparr.ts_http import ArchiveTSPlaybackService, StreamingTSHTTPResponse, TSHTTPResponse
from catchuparr.xc_runtime import _make_callbacks

FFMPEG = shutil.which("ffmpeg") and shutil.which("ffprobe")
COPY = [sys.executable, "-c", "import shutil,sys;shutil.copyfileobj(sys.stdin.buffer,sys.stdout.buffer)"]
AAC = [
    "ffmpeg", "-v", "error", "-i", "pipe:0", "-map", "0",
    "-c:v", "copy", "-c:a", "aac", "-f", "mpegts", "pipe:1",
]


class _Source:
    """An endless or finite archive body that records its release."""

    def __init__(self, chunks):
        self._chunks = iter(chunks)
        self.closed = threading.Event()

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._chunks)

    def close(self):
        self.closed.set()


def endless():
    while True:
        yield b"x" * 65536


class OutputProfileStreamTests(unittest.TestCase):
    def test_output_is_complete_and_source_is_released(self):
        payload = [bytes([index]) * 70_000 for index in range(40)]
        source = _Source(payload)
        stream = OutputProfileStream(source, COPY)
        self.assertTrue(stream.prime())
        self.assertEqual(b"".join(stream), b"".join(payload))
        self.assertTrue(source.closed.wait(2))
        self.assertEqual([0], [item.returncode for item in stream._processes])

    def test_client_disconnect_kills_the_command_and_releases_the_source(self):
        source = _Source(endless())
        stream = OutputProfileStream(source, COPY)
        next(stream)
        stream.close()
        self.assertTrue(source.closed.wait(2))
        self.assertIsNotNone(stream._processes[0].returncode)
        self.assertRaises(StopIteration, next, stream)
        self.assertFalse(stream._feeder.is_alive())

    def test_slow_client_applies_backpressure_to_the_archive(self):
        read = []

        def chunks():
            for index in range(1000):
                read.append(index)
                yield b"x" * 65536

        stream = OutputProfileStream(_Source(chunks()), COPY)
        next(stream)
        time.sleep(0.5)
        self.assertLess(len(read), 50)
        stream.close()

    def test_failing_command_is_reported_before_the_response_starts(self):
        source = _Source(endless())
        stream = OutputProfileStream(source, [sys.executable, "-c", "raise SystemExit('broken option')"])
        with self.assertLogs("catchuparr.output_profile", "WARNING") as logs:
            self.assertFalse(stream.prime())
        self.assertIn("broken option", logs.output[0])
        stream.close()
        self.assertTrue(source.closed.wait(2))

    def test_missing_command_raises_without_consuming_the_source(self):
        with self.assertRaises(FileNotFoundError):
            OutputProfileStream(_Source([]), ["catchuparr-missing-command"])

    def test_archive_failure_reaches_the_client_connection(self):
        def chunks():
            yield b"x" * 65536
            raise OSError("playback session was stopped")

        stream = OutputProfileStream(_Source(chunks()), COPY)
        with self.assertRaisesRegex(OSError, "stopped"):
            for _ in stream:
                pass


def _section_packet(pid, section):
    body = b"\x00" + section
    return bytes((0x47, 0x40 | pid >> 8, pid & 255, 0x10)) + body.ljust(184, b"\xff")


def _pat(pmt_pid=0x1000):
    return _section_packet(0, bytes((0, 0xB0, 13, 0, 1, 0xC1, 0, 0, 0, 1,
                                     0xE0 | pmt_pid >> 8, pmt_pid & 255)) + b"crc!")


def _pmt(*streams, language=b"deu"):
    body = b"".join(
        bytes((kind, 0xE1, index, 0xF0, 6, 0x0A, 4)) + language + b"\0"
        for index, kind in enumerate(streams)
    )
    header = bytes((0, 1, 0xC1, 0, 0, 0xE1, 0, 0xF0, 0))
    length = len(header) + len(body) + 4
    return _section_packet(0x1000, bytes((2, 0xB0, length)) + header + body + b"crc!")


MEDIA = bytes((0x47, 0x01, 0x00, 0x10)) + bytes(184)


class LayoutSplitterTests(unittest.TestCase):
    def split(self, data, size):
        splitter = _LayoutSplitter()
        parts = [b""]
        for offset in range(0, len(data), size):
            for block in splitter.feed(data[offset:offset + size]):
                if block is None:
                    parts.append(b"")
                else:
                    parts[-1] += block
        parts[-1] += splitter.flush()
        return parts

    def test_split_is_exact_at_the_pat_for_any_chunk_size(self):
        first = _pat() + _pmt(0x1B, 0x0F) + MEDIA * 5
        second = _pat() + _pmt(0x1B, 0x81, 0x0F) + MEDIA * 5
        for size in (100, 188, 376, 65536):
            with self.subTest(size=size):
                self.assertEqual([first + first, second], self.split(first + first + second, size))

    def test_language_change_and_unaligned_data_do_not_split(self):
        data = _pat() + _pmt(0x1B, 0x0F) + MEDIA + _pat() + _pmt(0x1B, 0x0F, language=b"eng") + MEDIA
        self.assertEqual([data], self.split(data, 188))
        self.assertEqual([b"not transport stream" * 50], self.split(b"not transport stream" * 50, 64))


class ResolveOutputProfileTests(unittest.TestCase):
    def resolve(self, query, properties):
        profiles = {2: "aac", 7: "small"}

        class Objects:
            @staticmethod
            def filter(*, id, is_active):
                assert is_active is True
                return SimpleNamespace(first=lambda: profiles.get(id))

        core, models = types.ModuleType("core"), types.ModuleType("core.models")
        models.OutputProfile = SimpleNamespace(objects=Objects)
        with patch.dict(sys.modules, {"core": core, "core.models": models}):
            return resolve_output_profile(
                SimpleNamespace(GET=query), SimpleNamespace(custom_properties=properties)
            )

    def test_selection_matches_live_playback(self):
        self.assertEqual("aac", self.resolve({}, {"output_profile": "2"}))
        self.assertEqual("small", self.resolve({"output_profile": "7"}, {"output_profile": 2}))
        # An explicit but unusable choice disables the user's default, as in live.
        self.assertIsNone(self.resolve({"output_profile": "99"}, {"output_profile": 2}))
        self.assertIsNone(self.resolve({"output_profile": "x"}, {"output_profile": 2}))
        self.assertIsNone(self.resolve({}, {}))
        self.assertIsNone(self.resolve({}, None))


class XCOutputProfileTests(unittest.TestCase):
    """The real TS service behind the XC callback, with a synthetic archive."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.store = ArchiveStore(self.root)
        self.start = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(hours=2)
        self.service = ArchiveTSPlaybackService(
            self.store, authorize_user_channel=lambda *_: True, catchup_enabled=lambda *_: True,
        )

    def add(self, path, offset, seconds, discontinuity=False):
        self.store.add_segment(
            "channel-9", path, self.start + timedelta(seconds=offset),
            self.start + timedelta(seconds=offset + seconds), discontinuity=discontinuity,
        )

    def serve(self, profile, *, method="GET", range_header=None):
        core = SimpleNamespace(parse_catchup_timestamp=lambda _: self.start)
        config = SimpleNamespace(channel_uuids=("channel-9",), archive_root=self.root)
        meta = {"HTTP_RANGE": range_header} if range_header else {}
        captured = []
        with (
            patch("catchuparr.xc_runtime._load_config", return_value=config),
            patch("catchuparr.xc_runtime._archive_store", return_value=self.store),
            patch("catchuparr.xc_runtime._ts_service", return_value=self.service),
            patch("catchuparr.xc_runtime._output_profile", return_value=profile),
            patch("catchuparr.stats.successful_playback"),
            patch("catchuparr.xc_runtime._to_django_response",
                  side_effect=lambda value, _: captured.append(value) or {}),
        ):
            _make_callbacks(SimpleNamespace(), core).serve_local_playback(
                SimpleNamespace(GET={}, META=meta, method=method),
                SimpleNamespace(id=9), SimpleNamespace(uuid="channel-9"), "synthetic", "1",
            )
        return captured[0]

    def active_leases(self):
        with self.service._connect() as db:
            return db.execute("SELECT COUNT(*) FROM ts_playback_sessions").fetchone()[0]

    @staticmethod
    def profile(command):
        return SimpleNamespace(id=2, build_command=lambda: command)

    def test_range_and_length_apply_only_without_a_profile(self):
        path = self.root / "synthetic.ts"
        path.write_bytes(MEDIA * 1000)
        self.add(path, 0, 6)

        raw = self.serve(None, range_header="bytes=188-")
        self.assertEqual((206, "bytes"), (raw.status, raw.headers["Accept-Ranges"]))
        self.assertEqual(MEDIA * 999, b"".join(raw))

        converted = self.serve(self.profile(COPY), range_header="bytes=188-")
        self.assertEqual((200, "none"), (converted.status, converted.headers["Accept-Ranges"]))
        for name in ("Content-Length", "Content-Range", "ETag"):
            self.assertNotIn(name, converted.headers)
        self.assertEqual(MEDIA * 1000, b"".join(converted))
        converted.close()

        head = self.serve(self.profile(["catchuparr-missing-command"]), method="HEAD")
        self.assertIsInstance(head, StreamingTSHTTPResponse)
        self.assertEqual((200, b""), (head.status, b"".join(head)))
        self.assertNotIn("Content-Length", head.headers)
        self.assertEqual(0, self.active_leases())

    def test_unusable_command_returns_503_and_releases_the_session(self):
        path = self.root / "synthetic.ts"
        path.write_bytes(MEDIA * 1000)
        self.add(path, 0, 6)
        for command in (["catchuparr-missing-command"], [sys.executable, "-c", "raise SystemExit(3)"]):
            with self.subTest(command=command[0]), self.assertLogs("catchuparr", "WARNING"):
                value = self.serve(self.profile(command))
                self.assertIsInstance(value, TSHTTPResponse)
                self.assertEqual(503, value.status)
                self.assertEqual(0, self.active_leases())

    @unittest.skipUnless(FFMPEG, "ffmpeg and ffprobe are required")
    def test_track_change_inside_a_programme_keeps_audio_and_a_continuous_clock(self):
        def fixture(name, *audio):
            path = self.root / name
            inputs, maps = [], ["-map", "0:v"]
            for index, _ in enumerate(audio, 1):
                inputs += ["-f", "lavfi", "-i", f"sine=frequency={index * 300}:sample_rate=48000"]
                maps += ["-map", f"{index}:a", f"-c:a:{index - 1}", audio[index - 1]]
            subprocess.run([
                "ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=25",
                *inputs, *maps, "-t", "6", "-c:v", "mpeg2video", "-bf", "2",
                "-f", "mpegts", str(path),
            ], check=True, capture_output=True, timeout=60)
            return path

        self.add(fixture("one.ts", "mp2"), 0, 6)
        self.add(fixture("two.ts", "ac3", "mp2"), 6, 6, discontinuity=True)
        value = self.serve(self.profile(AAC))
        output = self.root / "output.ts"
        output.write_bytes(b"".join(value))

        def probe(*arguments):
            return json.loads(subprocess.run(
                ["ffprobe", "-v", "error", "-of", "json", *arguments, str(output)],
                check=True, capture_output=True, timeout=60,
            ).stdout)

        streams = probe("-show_streams")["streams"]
        audio = {item["codec_name"] for item in streams if item["codec_type"] == "audio"}
        self.assertEqual({"aac"}, audio)
        packets = [
            float(item["dts_time"]) for item in
            probe("-select_streams", "v", "-show_entries", "packet=dts_time")["packets"]
        ]
        self.assertEqual(300, len(packets))
        self.assertEqual(sorted(packets), packets)
        self.assertAlmostEqual(12.1, packets[-1] - packets[0], delta=0.15)
        self.assertLess(max(b - a for a, b in zip(packets, packets[1:])), 0.25)
        first_audio = [
            float(item["pts_time"]) for item in
            probe("-select_streams", "a:0", "-show_entries", "packet=pts_time")["packets"]
        ]
        self.assertGreater(first_audio[-1] - first_audio[0], 11.5)


if __name__ == "__main__":
    unittest.main()
