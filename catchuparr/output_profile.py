"""Apply a Dispatcharr Output Profile to one archive playback response.

Live playback pipes a channel through ``OutputProfile.build_command()``: raw
MPEG-TS on stdin, the transformed stream on stdout. This module does the same
for one archive response. Every response owns its process, because archive
viewers are at different positions and cannot share output.
"""

from __future__ import annotations

import logging
import os
import queue
import select
import signal
import threading
import time
from typing import Iterator

from .engine.ts_timeline import (
    CLOCK_WRAP,
    PACKET_BYTES,
    PROBE_BYTES,
    SegmentClock,
    _payload,
    _pes_clock,
)

logger = logging.getLogger(__name__)

_READ_BYTES = 64 * 1024
_STDERR_TAIL_BYTES = 2048
# A PAT is held back only until the PMT that follows it is complete.
_MAX_HELD_BYTES = 64 * PACKET_BYTES
_EXIT_WAIT_SECONDS = 5.0
# Unprimed responses still stream; this only bounds how long the HTTP status
# can wait for proof that the profile command works.
START_TIMEOUT_SECONDS = 10.0


def resolve_output_profile(request, user):
    """Select the profile exactly as Dispatcharr's live proxy does.

    An explicit ``output_profile`` query parameter wins, even when it is
    invalid or inactive; otherwise the user's own setting applies.
    """
    value = getattr(request, "GET", {}).get("output_profile")
    if not value:
        properties = getattr(user, "custom_properties", None) or {}
        value = properties.get("output_profile")
    if not value:
        return None
    try:
        profile_id = int(value)
    except (TypeError, ValueError):
        return None
    from core.models import OutputProfile

    return OutputProfile.objects.filter(id=profile_id, is_active=True).first()


class _ProcessEnded(Exception):
    """The profile command stopped reading its input."""


class _ProfileProcess:
    """One profile command with nonblocking pipes.

    ``posix_spawn`` is required: under uWSGI with gevent, fork-based process
    creation can hang the worker.
    """

    def __init__(self, command: list[str]):
        self.input_clock: int | None = None
        self.returncode: int | None = None
        self.stderr_tail = b""
        self._lock = threading.Lock()
        pipes: list[int] = []
        try:
            for _ in range(3):
                pipes.extend(os.pipe())
            stdin_read, self.stdin, self.stdout, stdout_write, self.stderr, stderr_write = pipes
            self.pid = os.posix_spawnp(
                command[0], command, os.environ,
                file_actions=[
                    (os.POSIX_SPAWN_DUP2, stdin_read, 0),
                    (os.POSIX_SPAWN_DUP2, stdout_write, 1),
                    (os.POSIX_SPAWN_DUP2, stderr_write, 2),
                ],
                setsid=True,
                setsigdef=[signal.SIGPIPE],
            )
        except BaseException:
            for descriptor in pipes:
                os.close(descriptor)
            raise
        for descriptor in (stdin_read, stdout_write, stderr_write):
            os.close(descriptor)
        for descriptor in (self.stdin, self.stdout, self.stderr):
            os.set_blocking(descriptor, False)

    def close_stdin(self) -> None:
        """Called only by the feeding thread."""
        if self.stdin >= 0:
            os.close(self.stdin)
            self.stdin = -1

    def close_outputs(self) -> None:
        """Called only by the reading side."""
        for name in ("stdout", "stderr"):
            descriptor = getattr(self, name)
            if descriptor >= 0:
                os.close(descriptor)
                setattr(self, name, -1)

    def read_stderr(self) -> None:
        try:
            data = os.read(self.stderr, 4096)
        except BlockingIOError:
            return
        if data:
            self.stderr_tail = (self.stderr_tail + data)[-_STDERR_TAIL_BYTES:]
        else:
            os.close(self.stderr)
            self.stderr = -1

    def poll(self) -> int | None:
        with self._lock:
            if self.returncode is None:
                try:
                    pid, status = os.waitpid(self.pid, os.WNOHANG)
                except ChildProcessError:
                    self.returncode = -1
                else:
                    if pid:
                        self.returncode = os.waitstatus_to_exitcode(status)
            return self.returncode

    def kill(self) -> None:
        with self._lock:
            if self.returncode is None:
                try:
                    os.killpg(self.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass

    def reap(self, timeout: float) -> int | None:
        deadline = time.monotonic() + timeout
        while self.poll() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        if self.poll() is None:
            self.kill()
            deadline = time.monotonic() + 1.0
            while self.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
        return self.returncode


class _FirstClock:
    """Find the first video PTS, or the first audio PTS without video."""

    def __init__(self):
        self.value: int | None = None
        self.done = False
        self._scanned = 0

    def feed(self, data: bytes) -> None:
        for offset in range(0, len(data) - PACKET_BYTES + 1, PACKET_BYTES):
            if self.done:
                return
            self._scanned += PACKET_BYTES
            try:
                clock = _pes_clock(data[offset:offset + PACKET_BYTES])
            except ValueError:
                continue
            if clock is not None:
                stream, _, _, value = clock
                is_video = 0xE0 <= stream <= 0xEF
                if is_video or self.value is None:
                    self.value = value
                self.done = is_video
            if self._scanned >= PROBE_BYTES:
                self.done = True


def _pmt_signature(section: bytes):
    """Return the elementary stream layout of one complete PMT section."""
    end = len(section) - 4  # CRC
    at = 12 + (((section[10] & 0x0F) << 8) | section[11])
    streams = []
    while at + 5 <= end:
        pid = ((section[at + 1] & 0x1F) << 8) | section[at + 2]
        length = ((section[at + 3] & 0x0F) << 8) | section[at + 4]
        descriptors = section[at + 5:at + 5 + length]
        tags = []
        inner = 0
        while inner + 2 <= len(descriptors):
            tag, size = descriptors[inner], descriptors[inner + 1]
            # Language does not change the stream; a registration names its codec.
            if tag != 0x0A:
                tags.append((tag, descriptors[inner + 2:inner + 6] if tag == 0x05 else b""))
            inner += 2 + size
        streams.append((section[at], pid, tuple(tags)))
        at += 5 + length
    return tuple(streams)


class _LayoutSplitter:
    """Split MPEG-TS exactly before the PAT that announces a new layout.

    A running FFmpeg keeps the streams it found at startup. When the archive
    continues from a source with other tracks, it needs a fresh process.
    ``feed`` yields packet-aligned bytes, and ``None`` at a layout change.
    """

    def __init__(self):
        self._pending = b""
        self._pmt_pid: int | None = None
        self._layout = None
        self._section = b""
        self._aligned = True

    def feed(self, data: bytes) -> Iterator[bytes | None]:
        data = self._pending + data
        self._pending = b""
        if not self._aligned:
            yield data
            return
        usable = len(data) - len(data) % PACKET_BYTES
        start = 0
        held = None
        for offset in range(0, usable, PACKET_BYTES):
            if data[offset] != 0x47:
                self._aligned = False
                yield data[start:]
                return
            pid = ((data[offset + 1] & 0x1F) << 8) | data[offset + 2]
            if pid == 0:
                self._read_pat(data[offset:offset + PACKET_BYTES])
                held = offset
            elif pid == self._pmt_pid:
                layout = self._read_pmt(data[offset:offset + PACKET_BYTES])
                if layout is not None:
                    if self._layout is not None and layout != self._layout:
                        boundary = offset if held is None else held
                        if boundary > start:
                            yield data[start:boundary]
                        yield None
                        start = boundary
                    self._layout = layout
                    held = None
        if held is not None and usable - held <= _MAX_HELD_BYTES:
            # The PMT may follow in the next block; keep both together.
            self._section = b""
            if held > start:
                yield data[start:held]
            self._pending = data[held:]
            return
        if usable > start:
            yield data[start:usable]
        self._pending = data[usable:]

    def flush(self) -> bytes:
        data, self._pending = self._pending, b""
        return data

    def _read_pat(self, packet: bytes) -> None:
        section = self._section_start(packet)
        if section is None or len(section) < 12 or section[0] != 0x00:
            return
        end = min(len(section), 3 + (((section[1] & 0x0F) << 8) | section[2]) - 4)
        for at in range(8, end - 3, 4):
            if section[at] or section[at + 1]:  # Program 0 names the NIT.
                self._pmt_pid = ((section[at + 2] & 0x1F) << 8) | section[at + 3]
                return

    def _read_pmt(self, packet: bytes):
        if packet[1] & 0x40:
            self._section = self._section_start(packet) or b""
        elif self._section:
            try:
                offset = _payload(packet)
            except ValueError:
                offset = None
            if offset is not None:
                self._section += packet[offset:]
        section = self._section
        if len(section) < 3:
            return None
        length = 3 + (((section[1] & 0x0F) << 8) | section[2])
        if len(section) < length:
            return None
        self._section = b""
        if section[0] != 0x02 or length < 16:
            return None
        return _pmt_signature(section[:length])

    @staticmethod
    def _section_start(packet: bytes) -> bytes | None:
        if not packet[1] & 0x40:
            return None
        try:
            offset = _payload(packet)
        except ValueError:
            return None
        if offset is None:
            return None
        return packet[offset + 1 + packet[offset]:]


class _OutputClock:
    """Continue the first process's output clock in its replacements.

    Each process starts its own output timeline. The distance between two
    starts is known from the already continuous archive clock on their inputs.
    """

    def __init__(self):
        self._origin: tuple[int, int] | None = None
        self._reset(None)

    def _reset(self, process) -> None:
        self._process = process
        self._first = _FirstClock()
        self._pending = b""
        self._clock: SegmentClock | None = None
        self._position = 0
        self._passthrough = False

    def begin(self, process) -> None:
        if self._process is not None and self._origin is None:
            value, source = self._first.value, self._process.input_clock
            if value is not None and source is not None:
                self._origin = (value, source)
        self._reset(process)

    def feed(self, data: bytes, *, final: bool = False) -> bytes:
        if self._passthrough:
            return data
        self._pending += data
        usable = len(self._pending) - len(self._pending) % PACKET_BYTES
        block = self._pending[:usable]
        if self._origin is None:
            # The first process is never altered; only note where it started.
            if not self._first.done:
                self._first.feed(block)
                self._pending = self._pending[usable:]
            else:
                self._pending = b""
            return data
        if self._clock is None:
            finder = _FirstClock()
            finder.feed(block)
            if not finder.done and not final:
                return b""
            source = self._process.input_clock
            if finder.value is None or source is None:
                return self._give_up()
            value, origin = self._origin
            elapsed = (source - origin) % CLOCK_WRAP
            self._clock = SegmentClock(
                value + elapsed - finder.value, _first_adaptation_fields(block)
            )
            self._position = 0
        try:
            result = self._clock.transform(block, file_offset=self._position)
        except ValueError:
            return self._give_up()
        self._position += usable
        self._pending = self._pending[usable:]
        return result

    def _give_up(self) -> bytes:
        self._passthrough = True
        data, self._pending = self._pending, b""
        return data


def _first_adaptation_fields(data: bytes) -> tuple[int, ...]:
    seen = set()
    markers = []
    for offset in range(0, len(data), PACKET_BYTES):
        pid = ((data[offset + 1] & 0x1F) << 8) | data[offset + 2]
        if pid not in seen and data[offset + 3] & 0x20 and data[offset + 4] >= 1:
            seen.add(pid)
            markers.append(offset)
    return tuple(markers)


class OutputProfileStream:
    """Pipe an archive byte iterator through a profile command.

    A feeding thread (a greenlet under Dispatcharr's web workers) writes the
    archive while the response iterator reads. The pipes provide backpressure,
    so the command never runs far ahead of the client. Closing the stream
    kills the command and releases the archive iterator.
    """

    def __init__(self, source, command: list[str], *, label: str = ""):
        self._source = source
        self._command = list(command)
        self._label = label
        self._stopped = False
        self._finished = False
        self._error: BaseException | None = None
        self._first_chunk: bytes | None = None
        self._processes: list[_ProfileProcess] = []
        self._ready: queue.Queue = queue.Queue()
        self._current: _ProfileProcess | None = None
        self._clock = _OutputClock()
        first = self._spawn()
        self._feeder = threading.Thread(
            target=self._feed, args=(first,), daemon=True,
            name="catchuparr-output-profile",
        )
        self._feeder.start()

    def __iter__(self):
        return self

    def __next__(self) -> bytes:
        if self._first_chunk is not None:
            chunk, self._first_chunk = self._first_chunk, None
            return chunk
        chunk = self._read(None)
        if not chunk:
            self.close()
            if self._error is not None:
                raise self._error
            raise StopIteration
        return chunk

    def prime(self, timeout: float = START_TIMEOUT_SECONDS) -> bool:
        """Wait for output. False means the command ended without any."""
        self._first_chunk = self._read(time.monotonic() + timeout)
        return self._first_chunk is not None or not self._finished

    def close(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        for process in list(self._processes):
            process.kill()
        # The feeder owns stdin and the archive iterator. While it waits at the
        # live edge it notices the stop with the next segment or timeout.
        self._feeder.join(timeout=1.0)
        for process in list(self._processes):
            process.close_outputs()
            process.reap(1.0)

    def _spawn(self) -> _ProfileProcess:
        process = _ProfileProcess(self._command)
        self._processes.append(process)
        if self._stopped:
            process.kill()
        self._ready.put(process)
        return process

    def _feed(self, process: _ProfileProcess) -> None:
        splitter = _LayoutSplitter()
        clock = _FirstClock()
        try:
            for chunk in self._source:
                for block in splitter.feed(chunk):
                    if self._stopped:
                        return
                    if block is None:
                        logger.info(
                            "Archive track layout changed; restarting output profile %s",
                            self._label,
                        )
                        process.close_stdin()
                        process = self._spawn()
                        clock = _FirstClock()
                        continue
                    if not clock.done:
                        clock.feed(block)
                        process.input_clock = clock.value
                    self._write(process, block)
            self._write(process, splitter.flush())
        except _ProcessEnded:
            pass
        except BaseException as exc:  # Reported by the response iterator.
            self._error = exc
            for item in list(self._processes):
                item.kill()
        finally:
            process.close_stdin()
            try:
                close = getattr(self._source, "close", None)
                if close is not None:
                    close()
            except Exception:
                logger.exception("Could not release archive playback")
            finally:
                self._ready.put(None)
                if self._stopped:
                    process.reap(1.0)

    def _write(self, process: _ProfileProcess, data: bytes) -> None:
        view = memoryview(data)
        while view:
            if self._stopped:
                raise _ProcessEnded
            try:
                view = view[os.write(process.stdin, view):]
            except BlockingIOError:
                select.select([], [process.stdin], [], 1.0)
            except OSError as exc:
                raise _ProcessEnded from exc

    def _read(self, deadline: float | None) -> bytes | None:
        """Return output, or None at the end or when the deadline passes."""
        while not self._finished and not self._stopped:
            wait = 1.0
            if deadline is not None:
                wait = min(wait, deadline - time.monotonic())
                if wait <= 0:
                    return None
            process = self._current
            if process is None:
                try:
                    process = self._ready.get(timeout=wait)
                except queue.Empty:
                    continue
                if process is None:
                    self._finished = True
                    return None
                self._current = process
                self._clock.begin(process)
            watched = [fd for fd in (process.stdout, process.stderr) if fd >= 0]
            readable, _, _ = select.select(watched, [], [], wait)
            if process.stderr in readable:
                process.read_stderr()
            if process.stdout not in readable:
                continue
            try:
                data = os.read(process.stdout, _READ_BYTES)
            except BlockingIOError:
                continue
            result = self._clock.feed(data, final=not data)
            if not data:
                self._retire(process)
                self._current = None
            if result:
                return result
        return None

    def _retire(self, process: _ProfileProcess) -> None:
        returncode = process.reap(_EXIT_WAIT_SECONDS)
        if returncode and self._error is None and not self._stopped:
            lines = process.stderr_tail.decode("utf-8", "replace").split("\n")
            logger.warning(
                "Output profile %s exited with code %s: %s",
                self._label, returncode, " | ".join(line.strip() for line in lines[-4:] if line.strip()),
            )
        process.close_outputs()


__all__ = ["OutputProfileStream", "resolve_output_profile"]
