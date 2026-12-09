"""Crash-consistent durable input, identity and acknowledgement pipeline.

The baseline keeps three pieces of state apart:

* ``Session`` parses the byte stream and owns parser/channel assembly state
  plus the in-memory ``Delivery`` pending/acknowledged identity sets;
* ``ReceiptSink`` (or any consumer) keeps the observable consumption receipts
  in its own in-memory list;
* ``Session.export_state`` is a snapshot the *caller* must persist on its own
  schedule.

If the consumer has accepted a message but the durable snapshot still predates
that delivery, exiting and restoring the old snapshot redelivers the same
identity (the window demonstrated by ``tests/test_consumer.py``).

``DurablePipeline`` makes input reception progress, message identity and
consumption confirmation one restart-safe unit.  A work directory holds:

``checkpoint.json``
    Atomically replaced (temp file + fsync + ``os.replace`` + directory
    fsync) snapshot containing the parser ``Session`` state, the input offset
    and the compacted durable receipt ledger.

``journal.log``
    Append-only JSON-lines write-ahead log of the events not yet folded into
    the checkpoint: ``init`` / ``msg`` / ``receipt`` / ``ack`` / ``anchor``.
    Every record is flushed and fsynced before the guarded step returns.
    After a checkpoint is durable the log is rotated to a single anchor, so
    the persistent state stays close to one snapshot in size.

For every message identity ``(channel, epoch, index)`` the commit order is:

1. append+fsync ``msg``   -- identity and payload are durable;
2. call the pluggable consumer's ``accept`` (the real consumption action);
3. append+fsync ``receipt`` -- the consumption outcome is durable;
4. the ``after-deliver`` interruption point may kill the process here;
5. append+fsync ``ack`` and update the in-memory ``Delivery``;
6. the ``after-ack`` interruption point may kill the process here;
7. the driver checkpoints at chunk boundaries.

Recovery loads the newest checkpoint, replays the WAL tail and re-feeds the
stream from the checkpoint offset (the same byte-boundary restoration that
``Session.restore`` already proves).  An identity with a durable receipt is
reconciled as already consumed and is never handed to the consumer twice;
its missing ``ack`` is closed out.  Consequently the final receipt ledger is
identical to an uninterrupted run for every transport block cut.

Channel cancellation is unchanged v2 semantics: a ``CANCEL`` only resets the
matching channel epoch and ``Delivery.cancel_epoch`` only deletes pending
identities whose first two tuple entries are that ``(channel, epoch)``, so
other channels' pending messages are unaffected.

The module is stdlib only and also exposes a command line used by the
cross-process interruption tests::

    python3 -m adc012.durable run      --workdir D --stream S [--crash POINT]
    python3 -m adc012.durable recover  --workdir D [--stream S]
    python3 -m adc012.durable verify   [--chunk 31]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Callable

from .consumer import ReceiptSink
from .delivery import DeliveredMessage
from .protocol_v2 import END, OPEN, FrameV2, encode
from .session import Session

FORMAT_VERSION = 1
CRASH_EXIT_CODE = 86
CRASH_POINTS = ("after-deliver", "after-ack")
PROJECT_ROOT = Path(__file__).resolve().parent.parent

#: A receipt ledger entry is ``(identity, payload)`` where identity is
#: ``(channel, epoch, index)`` -- the same shape as ``ReceiptSink.receipts``.
Receipt = tuple[tuple[int, int, int], bytes]
CrashHandler = Callable[[str, DeliveredMessage], None]


class DurableCrash(RuntimeError):
    """Raised by the in-process crash handler to simulate a hard kill.

    The worker object is abandoned exactly as a killed process would be: no
    cleanup hooks run and only fsynced files survive.
    """

    def __init__(self, point: str, identity: tuple[int, int, int]):
        super().__init__(f"simulated crash at {point} for identity {identity}")
        self.point = point
        self.identity = identity


class VerificationError(RuntimeError):
    pass


def fsync_directory(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def directory_size(path: Path | str) -> int:
    """Total bytes of regular files under ``path`` (persistent footprint)."""
    root = Path(path)
    if not root.exists():
        return 0
    total = 0
    for child in root.rglob("*"):
        if child.is_file():
            try:
                total += child.stat().st_size
            except FileNotFoundError:
                pass
    return total


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    return events


class Journal:
    """Append-only JSON-lines event log.

    With ``path=None`` events live only in memory (used by fast exhaustive
    cut tests).  On disk every append is flushed and optionally fsynced.
    """

    def __init__(self, path: Path | str | None = None, fsync: bool = True):
        self.path = Path(path) if path is not None else None
        self.fsync = bool(fsync) and self.path is not None
        self.events: list[dict[str, Any]] = []
        self._seq = 0
        self._fh = None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                self.events = read_jsonl(self.path)
                self._seq = max((int(event.get("seq", 0)) for event in self.events),
                                default=0)
            self._fh = open(self.path, "ab")

    @property
    def last_seq(self) -> int:
        return self._seq

    def append(self, record: dict[str, Any]) -> dict[str, Any]:
        self._seq += 1
        event = dict(record)
        event["seq"] = self._seq
        self.events.append(event)
        if self._fh is not None:
            line = (json.dumps(event, sort_keys=True, separators=(",", ":"))
                    + "\n").encode("utf-8")
            self._fh.write(line)
            self._fh.flush()
            if self.fsync:
                os.fsync(self._fh.fileno())
        return event

    def rotate(self, anchor_seq: int) -> None:
        """Replace the log with a single anchor covering ``anchor_seq``."""
        anchor = {"type": "anchor", "seq": int(anchor_seq)}
        self.events = [anchor]
        self._seq = int(anchor_seq)
        if self.path is None:
            return
        if self._fh is not None:
            self._fh.flush()
            if self.fsync:
                os.fsync(self._fh.fileno())
            self._fh.close()
            self._fh = None
        tmp = self.path.with_name(self.path.name + ".tmp")
        with open(tmp, "wb") as handle:
            handle.write((json.dumps(anchor, sort_keys=True,
                                     separators=(",", ":")) + "\n").encode("utf-8"))
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())
        os.replace(tmp, self.path)
        if self.fsync:
            fsync_directory(self.path.parent)
        self._fh = open(self.path, "ab")

    def close(self) -> None:
        if self._fh is not None:
            self._fh.flush()
            self._fh.close()
            self._fh = None


class MemoryStore:
    """In-memory persistence with the same checkpoint/WAL semantics."""

    def __init__(self):
        self.journal = Journal(None)
        self._checkpoint: dict[str, Any] | None = None

    def load_checkpoint(self) -> dict[str, Any] | None:
        return self._checkpoint

    def save_checkpoint(self, checkpoint: dict[str, Any]) -> None:
        self._checkpoint = checkpoint

    def rotate_journal(self, seq: int) -> None:
        self.journal.rotate(seq)


class DiskStore:
    """Directory-backed store: ``checkpoint.json`` + ``journal.log``."""

    def __init__(self, workdir: Path | str, fsync: bool = True):
        self.dir = Path(workdir)
        self.dir.mkdir(parents=True, exist_ok=True)
        # A crash while writing a temp file leaves stale temps; drop them so
        # recovery only ever reads the atomically replaced final files.
        for name in ("checkpoint.json.tmp", "journal.log.tmp"):
            try:
                (self.dir / name).unlink()
            except FileNotFoundError:
                pass
        self.fsync = bool(fsync)
        self.journal = Journal(self.dir / "journal.log", fsync=self.fsync)
        self.checkpoint_path = self.dir / "checkpoint.json"

    def load_checkpoint(self) -> dict[str, Any] | None:
        if not self.checkpoint_path.exists():
            return None
        with open(self.checkpoint_path, "r", encoding="utf-8") as handle:
            return json.load(handle)

    def save_checkpoint(self, checkpoint: dict[str, Any]) -> None:
        tmp = self.checkpoint_path.with_name(self.checkpoint_path.name + ".tmp")
        body = json.dumps(checkpoint, sort_keys=True, separators=(",", ":")).encode("utf-8")
        with open(tmp, "wb") as handle:
            handle.write(body)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())
        os.replace(tmp, self.checkpoint_path)
        if self.fsync:
            fsync_directory(self.dir)

    def rotate_journal(self, seq: int) -> None:
        self.journal.rotate(seq)

    def close(self) -> None:
        self.journal.close()


def write_receipt_ledger(workdir: Path | str, receipts: list[Receipt]) -> Path:
    document = {
        "version": FORMAT_VERSION,
        "count": len(receipts),
        "receipts": [
            {"id": [channel, epoch, index], "payload_hex": payload.hex()}
            for (channel, epoch, index), payload in receipts
        ],
    }
    path = Path(workdir) / "receipts.final.json"
    path.write_text(json.dumps(document, sort_keys=True, separators=(",", ":")),
                    encoding="utf-8")
    return path


def load_receipt_ledger(path: Path | str) -> list[Receipt]:
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    return [
        (tuple(item["id"]), bytes.fromhex(item["payload_hex"]))  # type: ignore[arg-type]
        for item in document["receipts"]
    ]


def demo_stream() -> bytes:
    """The same 400-message interleaved v2 stream used by bench_session."""
    frames = [FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN)]
    for index in range(200):
        frames.append(FrameV2(1, 1, index, END, f"one-{index}".encode()))
        frames.append(FrameV2(2, 1, index, END, f"two-{index}".encode()))
    return b"".join(encode(frame) for frame in frames)


class DurablePipeline:
    """Drive :class:`Session` through crash-consistent delivery transactions."""

    def __init__(self, store: MemoryStore | DiskStore, consumer: Any | None = None,
                 crash: str | None = None, on_crash: CrashHandler | None = None):
        self.store = store
        self.consumer = consumer if consumer is not None else ReceiptSink()
        if crash is not None and crash not in CRASH_POINTS:
            raise ValueError(f"unknown crash point: {crash!r}")
        self.crash = crash
        self.on_crash = on_crash
        self.session = Session()
        self.offset = 0
        self._ledger: list[Receipt] = []
        self._receipt_ids: set[tuple[int, int, int]] = set()
        self._msg_ids: set[tuple[int, int, int]] = set()
        self._acked_tail: set[tuple[int, int, int]] = set()
        self._cp_seq = 0
        self._actual_deliveries = 0

        checkpoint = store.load_checkpoint()
        if checkpoint is not None:
            self._restore_checkpoint(checkpoint)
        self._replay_wal_tail()

    # ---- construction -------------------------------------------------

    @classmethod
    def create(cls, workdir: Path | str | None = None, consumer: Any | None = None,
               fsync: bool = True, crash: str | None = None,
               on_crash: CrashHandler | None = None) -> "DurablePipeline":
        """Create a fresh store (disk when ``workdir`` given, else memory)."""
        store: MemoryStore | DiskStore = (
            DiskStore(workdir, fsync=fsync) if workdir is not None else MemoryStore()
        )
        pipeline = cls(store, consumer=consumer, crash=crash, on_crash=on_crash)
        # Durable empty checkpoint at offset 0 so every recovery has a snapshot.
        pipeline.checkpoint()
        return pipeline

    @classmethod
    def open(cls, workdir: Path | str, consumer: Any | None = None,
             fsync: bool = True, crash: str | None = None,
             on_crash: CrashHandler | None = None) -> "DurablePipeline":
        """Reopen a directory store after a process exit."""
        return cls(DiskStore(workdir, fsync=fsync), consumer=consumer,
                   crash=crash, on_crash=on_crash)

    def close(self) -> None:
        journal = getattr(self.store, "journal", None)
        if journal is not None:
            journal.close()

    # ---- persistence/recovery -----------------------------------------

    def _restore_checkpoint(self, checkpoint: dict[str, Any]) -> None:
        if checkpoint.get("version") != FORMAT_VERSION:
            raise ValueError("unsupported durable checkpoint version")
        state = checkpoint.get("session_state")
        if not isinstance(state, str):
            raise ValueError("checkpoint missing session_state")
        self.session = Session.restore(state)
        self.offset = int(checkpoint.get("offset", 0))
        self._cp_seq = int(checkpoint.get("journal_seq", 0))
        for raw_identity, payload_hex in checkpoint.get("receipts", []):
            identity = tuple(raw_identity)  # type: ignore[assignment]
            receipt: Receipt = (identity, bytes.fromhex(payload_hex))  # type: ignore[arg-type]
            self._ledger.append(receipt)
            self._receipt_ids.add(identity)  # type: ignore[arg-type]

    def _replay_wal_tail(self) -> None:
        for event in self.store.journal.events:
            seq = int(event.get("seq", 0))
            if seq <= self._cp_seq:
                continue
            kind = event.get("type")
            raw_id = event.get("id")
            identity = tuple(raw_id) if raw_id is not None else None
            if kind == "msg" and identity is not None:
                self._msg_ids.add(identity)  # type: ignore[arg-type]
            elif kind == "receipt" and identity is not None:
                self._receipt_ids.add(identity)  # type: ignore[arg-type]
                self._ledger.append(
                    (identity, bytes.fromhex(event["payload_hex"])))  # type: ignore[arg-type]
            elif kind == "ack" and identity is not None:
                self._acked_tail.add(identity)  # type: ignore[arg-type]
            # "init" and "anchor" carry no delivery state.

    def checkpoint(self) -> dict[str, Any]:
        """Atomically persist parser state, offset and the receipt ledger."""
        checkpoint = {
            "version": FORMAT_VERSION,
            "offset": self.offset,
            "journal_seq": self.store.journal.last_seq,
            "session_state": self.session.export_state(),
            "receipts": [
                [list(identity), payload.hex()]
                for identity, payload in self._ledger
            ],
        }
        self.store.save_checkpoint(checkpoint)
        # The checkpoint now contains every event up to last_seq; compact WAL.
        self.store.rotate_journal(self.store.journal.last_seq)
        self._cp_seq = self.store.journal.last_seq
        return checkpoint

    # ---- driving ------------------------------------------------------

    def _append_init(self, data: bytes) -> None:
        self.store.journal.append({
            "type": "init",
            "stream_bytes": len(data),
            "stream_sha256": hashlib.sha256(data).hexdigest(),
        })

    def feed(self, chunk: bytes) -> None:
        """Feed one transport block and transactionally drain new messages."""
        chunk = bytes(chunk)
        self.offset += len(chunk)
        self.session.feed(chunk)
        # Drain in Delivery publish order; every message is committed or the
        # exception aborts the run before its checkpoint advances.
        for message in tuple(self.session.delivery.pending()):
            self._deliver(message)

    def run(self, data: bytes, chunk_size: int = 31,
            checkpoint_every: int = 1) -> list[Receipt]:
        """Process a complete stream from a freshly created pipeline."""
        if chunk_size < 1:
            raise ValueError("chunk_size must be positive")
        data = bytes(data)
        self._append_init(data)
        for index, start in enumerate(range(0, len(data), chunk_size), start=1):
            self.feed(data[start:start + chunk_size])
            if checkpoint_every and index % checkpoint_every == 0:
                self.checkpoint()
        self.session.finish()
        self.checkpoint()
        return list(self._ledger)

    def resume(self, data: bytes, chunk_size: int = 31,
               checkpoint_every: int = 64) -> list[Receipt]:
        """Continue an opened pipeline using its checkpoint offset."""
        if chunk_size < 1:
            raise ValueError("chunk_size must be positive")
        data = bytes(data)
        tail = data[self.offset:]
        for index, start in enumerate(range(0, len(tail), chunk_size), start=1):
            self.feed(tail[start:start + chunk_size])
            if checkpoint_every and index % checkpoint_every == 0:
                self.checkpoint()
        self.session.finish()
        self.checkpoint()
        return list(self._ledger)

    def finish(self) -> None:
        self.session.finish()

    def receipts(self) -> list[Receipt]:
        """Durable receipt ledger in commit/delivery order."""
        return list(self._ledger)

    # ---- per-message transaction -------------------------------------

    def _fire_crash(self, point: str, message: DeliveredMessage) -> None:
        if self.crash != point or self._actual_deliveries != 1:
            return
        if self.on_crash is not None:
            self.on_crash(point, message)
        raise DurableCrash(point, message.identity)

    def _reconcile_committed(self, message: DeliveredMessage) -> None:
        """A durable receipt already exists (crash between receipt and ack)."""
        identity = message.identity
        try:
            self.session.delivery.acknowledge(identity)
        except ValueError:
            # The restored snapshot may already carry the acknowledgement.
            if identity not in self.session.delivery._acknowledged:  # noqa: SLF001
                raise
        if identity not in self._acked_tail:
            self.store.journal.append({"type": "ack", "id": list(identity)})
            self._acked_tail.add(identity)

    def _deliver(self, message: DeliveredMessage) -> None:
        identity = message.identity

        # Already consumed in an earlier process incarnation: reconcile only.
        if identity in self._receipt_ids:
            self._reconcile_committed(message)
            return

        # 1. Durable message identity/content before any consumer action.
        if identity not in self._msg_ids:
            self.store.journal.append({
                "type": "msg",
                "id": list(identity),
                "channel": message.channel,
                "epoch": message.epoch,
                "index": message.index,
                "payload_hex": message.payload.hex(),
            })
            self._msg_ids.add(identity)

        # 2. The consumer processes the message (the real side effect).
        self.consumer.accept(message)

        # 3. Durable consumption receipt.
        self.store.journal.append({
            "type": "receipt",
            "id": list(identity),
            "payload_hex": message.payload.hex(),
        })
        self._ledger.append((identity, message.payload))
        self._receipt_ids.add(identity)
        self._actual_deliveries += 1

        # 4. Interruption immediately after first delivery.
        self._fire_crash("after-deliver", message)

        # 5. Durable session confirmation, then in-memory bookkeeping.
        self.store.journal.append({"type": "ack", "id": list(identity)})
        self._acked_tail.add(identity)
        self.session.delivery.acknowledge(identity)

        # 6. Interruption immediately after acknowledgement completed.
        self._fire_crash("after-ack", message)


# ---------------------------------------------------------------------------
# Cross-process verification orchestration
# ---------------------------------------------------------------------------

def _child_environment() -> dict[str, str]:
    env = dict(os.environ)
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(PROJECT_ROOT) + (os.pathsep + existing if existing else "")
    env["PYTHONIOENCODING"] = "utf-8"
    env["PYTHONUNBUFFERED"] = "1"
    return env


def _invoke_cli(*args: str, timeout: int = 300) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "adc012.durable", *args],
        cwd=str(PROJECT_ROOT), env=_child_environment(),
        capture_output=True, text=True, timeout=timeout,
    )


def verify_crash_scenarios(chunk_size: int = 31,
                            base_dir: Path | str | None = None) -> dict[str, Any]:
    """Run the exact two-kill-point procedure in real child processes.

    A clean ``run`` produces the continuous-reference receipt ledger; then, for
    each crash point, a child is hard-killed (``os._exit``) at the first
    message and a second child recovers the same work directory.  The recovered
    ledger must equal the continuous one and contain every identity once.
    """
    data = demo_stream()
    base = Path(base_dir) if base_dir is not None else Path(
        tempfile.mkdtemp(prefix="adc012-durable-verify-"))
    base.mkdir(parents=True, exist_ok=True)
    stream_file = base / "stream.bin"
    stream_file.write_bytes(data)

    report: dict[str, Any] = {
        "kind": "adc012-durable-crash-verification",
        "chunk_size": chunk_size,
        "input_bytes": len(data),
        "base_dir": str(base),
        "messages": 0,
        "reference": None,
        "scenarios": {},
        "identical_to_continuous": False,
    }

    ref_dir = base / "reference"
    ref = _invoke_cli("run", "--workdir", str(ref_dir),
                      "--stream", str(stream_file), "--chunk", str(chunk_size))
    if ref.returncode != 0:
        raise VerificationError(
            f"reference run failed ({ref.returncode}): {ref.stderr[-2000:]}")
    expected = load_receipt_ledger(ref_dir / "receipts.final.json")
    report["messages"] = len(expected)
    report["reference"] = {
        "returncode": ref.returncode,
        "receipts": len(expected),
        "workdir_bytes": directory_size(ref_dir),
    }

    all_ok = True
    for point in CRASH_POINTS:
        crash_dir = base / f"crash_{point.replace('-', '_')}"
        crashed = _invoke_cli(
            "run", "--workdir", str(crash_dir), "--stream", str(stream_file),
            "--chunk", str(chunk_size), "--crash", point)
        crash_killed = crashed.returncode == CRASH_EXIT_CODE
        crash_workdir_bytes = directory_size(crash_dir)

        recovered = _invoke_cli(
            "recover", "--workdir", str(crash_dir), "--chunk", str(chunk_size))
        if recovered.returncode != 0:
            raise VerificationError(
                f"recovery for {point} failed ({recovered.returncode}): "
                f"{recovered.stderr[-2000:]}")

        actual = load_receipt_ledger(crash_dir / "receipts.final.json")
        identities = [identity for identity, _ in actual]
        identical = actual == expected
        unique = len(set(identities)) == len(identities)
        ok = crash_killed and identical and unique
        all_ok = all_ok and ok
        report["scenarios"][point] = {
            "crash_returncode": crashed.returncode,
            "crash_expected_exit_code": CRASH_EXIT_CODE,
            "crash_killed_hard": crash_killed,
            "crash_workdir_bytes": crash_workdir_bytes,
            "recover_returncode": recovered.returncode,
            "recovered_workdir_bytes": directory_size(crash_dir),
            "receipts": len(actual),
            "unique_identities": len(set(identities)),
            "identical_to_continuous": identical,
            "no_duplicate_identity": unique,
            "ok": ok,
            "crash_marker": (crashed.stderr.strip().splitlines() or [""])[-1],
            "recover_stdout": (recovered.stdout.strip().splitlines() or [""])[-1],
        }

    report["identical_to_continuous"] = all_ok
    return report


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def _cmd_run(args: argparse.Namespace) -> int:
    stream = Path(args.stream)
    data = stream.read_bytes()
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    # Keep the transport bytes next to the state so recovery is self-contained.
    stream_copy = workdir / "stream.bin"
    with open(stream_copy, "wb") as handle:
        handle.write(data)
        handle.flush()
        if args.fsync:
            os.fsync(handle.fileno())

    def hard_crash(point: str, message: DeliveredMessage) -> None:
        sys.stderr.write(
            f"[adc012-durable] hard interrupt at {point}: "
            f"identity={message.identity} payload_bytes={len(message.payload)}\n")
        sys.stderr.flush()
        os._exit(CRASH_EXIT_CODE)

    pipeline = DurablePipeline.create(
        workdir, consumer=ReceiptSink(), fsync=bool(args.fsync),
        crash=args.crash,
        on_crash=hard_crash if args.crash is not None else None)
    receipts = pipeline.run(data, chunk_size=args.chunk, checkpoint_every=1)
    pipeline.close()
    write_receipt_ledger(workdir, receipts)
    (workdir / "result.json").write_text(json.dumps({
        "ok": True, "status": "complete", "count": len(receipts),
        "chunk_size": args.chunk, "crash": args.crash,
    }, sort_keys=True), encoding="utf-8")
    print(json.dumps({"ok": True, "status": "complete",
                      "workdir": str(workdir), "count": len(receipts)},
                     sort_keys=True))
    return 0


def _cmd_recover(args: argparse.Namespace) -> int:
    workdir = Path(args.workdir)
    stream = Path(args.stream) if args.stream else workdir / "stream.bin"
    data = stream.read_bytes()
    sink = ReceiptSink()
    pipeline = DurablePipeline.open(workdir, consumer=sink, fsync=bool(args.fsync))
    receipts = pipeline.resume(data, chunk_size=args.chunk,
                               checkpoint_every=args.checkpoint_every)
    pipeline.close()
    write_receipt_ledger(workdir, receipts)
    (workdir / "result.json").write_text(json.dumps({
        "ok": True, "status": "recovered", "count": len(receipts),
        "consumer_calls_in_this_process": len(sink.receipts),
        "chunk_size": args.chunk,
    }, sort_keys=True), encoding="utf-8")
    print(json.dumps({"ok": True, "status": "recovered",
                      "workdir": str(workdir), "count": len(receipts),
                      "consumer_calls_in_this_process": len(sink.receipts)},
                     sort_keys=True))
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    report = verify_crash_scenarios(chunk_size=args.chunk)
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if report["identical_to_continuous"] else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python3 -m adc012.durable",
        description="Crash-consistent durable stream delivery pipeline.")
    sub = parser.add_subparsers(dest="command", required=True)

    run_parser = sub.add_parser("run", help="process a stream into a work directory")
    run_parser.add_argument("--workdir", required=True)
    run_parser.add_argument("--stream", required=True)
    run_parser.add_argument("--chunk", type=int, default=31)
    run_parser.add_argument("--crash", choices=CRASH_POINTS, default=None)
    run_parser.add_argument("--fsync", type=int, default=1, choices=(0, 1))
    run_parser.set_defaults(func=_cmd_run)

    recover_parser = sub.add_parser("recover", help="recover a work directory")
    recover_parser.add_argument("--workdir", required=True)
    recover_parser.add_argument("--stream", default=None)
    recover_parser.add_argument("--chunk", type=int, default=31)
    recover_parser.add_argument("--checkpoint-every", type=int, default=64)
    recover_parser.add_argument("--fsync", type=int, default=1, choices=(0, 1))
    recover_parser.set_defaults(func=_cmd_recover)

    verify_parser = sub.add_parser(
        "verify", help="run both first-message kill points in subprocesses")
    verify_parser.add_argument("--chunk", type=int, default=31)
    verify_parser.set_defaults(func=_cmd_verify)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
