"""Benchmark durable checkpoint recovery against a full stream re-parse.

This is the Feature iteration companion to ``bench_session.py``.  It reports,
on the same 400-message / 6198-byte interleaved v2 stream:

* ``reparse_full`` -- parsing the whole stream from scratch with ``Session``;
* ``checkpoint_recover_parse`` -- loading the ``checkpoint.json`` written by
  ``DurablePipeline`` at the same midpoint cut used by ``bench_session`` and
  parsing only the remaining tail (the recovery path itself);
* ``pipeline_recover_wal`` -- full ``DurablePipeline.open + resume`` with the
  WAL transaction path (fsync disabled for the timed compute path);
* the existing ``bench_session`` continuous / checkpoint-restore timings and
  its midpoint ``snapshot_bytes`` reference (28,307 bytes on this fixture);
* the durable work directory's persistent byte high-water mark (checkpoint +
  rotated WAL + stream copy), compared with the session snapshot reference.

Run: ``python3 bench_durable.py``
"""
from __future__ import annotations

import json
import shutil
import statistics
import tempfile
import time
import tracemalloc
from pathlib import Path

from adc012.consumer import ReceiptSink, drain
from adc012.durable import DurablePipeline, demo_stream
from adc012.session import Session
from bench_session import run as reference_session_run

CHUNK = 31


def canonical_receipts(data: bytes):
    """Independent continuous reference via the baseline Session + drain."""
    session = Session()
    for offset in range(0, len(data), CHUNK):
        session.feed(data[offset:offset + CHUNK])
    session.finish()
    sink = ReceiptSink()
    drain(session, sink)
    return sink.receipts


def directory_bytes(path: Path) -> int:
    total = 0
    for child in Path(path).rglob("*"):
        if child.is_file():
            try:
                total += child.stat().st_size
            except FileNotFoundError:
                pass
    return total


def timed_median(fn, runs: int = 9) -> tuple[float, list[float]]:
    fn()  # warmup / one-time setup effects
    samples = []
    for _ in range(runs):
        start = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - start) * 1000.0)
    return statistics.median(samples), samples


def prepare_midpoint(workdir: Path, data: bytes, fsync: bool = False) -> int:
    """Build a durable checkpoint at len(data)//2 using the same chunk plan
    as ``bench_session.run(data, checkpoint=True)``."""
    midpoint = len(data) // 2
    pipeline = DurablePipeline.create(workdir, consumer=ReceiptSink(), fsync=fsync)
    for offset in range(0, midpoint, CHUNK):
        pipeline.feed(data[offset:min(offset + CHUNK, midpoint)])
        pipeline.checkpoint()
    pipeline.close()
    return midpoint


def reparse_full(data: bytes) -> int:
    session = Session()
    for offset in range(0, len(data), CHUNK):
        session.feed(data[offset:offset + CHUNK])
    session.finish()
    return len(session.delivery.pending())


def checkpoint_recover_parse(workdir: Path, data: bytes, midpoint: int) -> int:
    """Restore the durable checkpoint's parser state and parse only the tail."""
    checkpoint = json.loads((workdir / "checkpoint.json").read_text(encoding="utf-8"))
    session = Session.restore(checkpoint["session_state"])
    for offset in range(midpoint, len(data), CHUNK):
        session.feed(data[offset:offset + CHUNK])
    session.finish()
    return len(session.delivery.pending())


def pipeline_recover(workdir: Path, data: bytes) -> list:
    pipeline = DurablePipeline.open(workdir, consumer=ReceiptSink(), fsync=False)
    receipts = pipeline.resume(data, chunk_size=CHUNK, checkpoint_every=10 ** 9)
    pipeline.close()
    return receipts


def measure(runs: int = 9) -> dict:
    data = demo_stream()
    expected = canonical_receipts(data)
    assert len(expected) == 400

    temp_dirs: list[Path] = []

    def mkdtemp(prefix: str) -> Path:
        directory = Path(tempfile.mkdtemp(prefix=prefix))
        temp_dirs.append(directory)
        return directory

    # ---- reference numbers from the existing session benchmark ----------
    _reference_output, reference_snapshot_bytes = reference_session_run(data, True)
    ref_continuous_ms, ref_continuous_samples = timed_median(
        lambda: reference_session_run(data, False), runs)
    ref_restored_ms, ref_restored_samples = timed_median(
        lambda: reference_session_run(data, True), runs)

    # ---- from-scratch parse baseline ------------------------------------
    reparse_ms, reparse_samples = timed_median(lambda: reparse_full(data), runs)

    # ---- checkpoint recovery (parser path through our checkpoint file) --
    parse_dir = mkdtemp(prefix="adc012-bench-parse-")
    midpoint = prepare_midpoint(parse_dir, data, fsync=False)
    midpoint_checkpoint_bytes = (parse_dir / "checkpoint.json").stat().st_size

    recover_parse_ms, recover_parse_samples = timed_median(
        lambda: checkpoint_recover_parse(parse_dir, data, midpoint), runs)

    # ---- full durable pipeline recovery with WAL (no per-record fsync) --
    wal_dir = mkdtemp(prefix="adc012-bench-wal-")
    prepare_midpoint(wal_dir, data, fsync=False)
    wal_recovered = pipeline_recover(wal_dir, data)
    assert wal_recovered == expected, "WAL recovery ledger diverged"
    # Each timed iteration gets a freshly prepared midpoint store because
    # recovery folds the WAL into the final checkpoint.
    wal_samples = []
    for _ in range(runs):
        run_dir = mkdtemp(prefix="adc012-bench-waliter-")
        prepare_midpoint(run_dir, data, fsync=False)
        start = time.perf_counter()
        got = pipeline_recover(run_dir, data)
        wal_samples.append((time.perf_counter() - start) * 1000.0)
        assert got == expected
    wal_recover_ms = statistics.median(wal_samples)

    # ---- tracemalloc peaks for the two parse paths ----------------------
    tracemalloc.start()
    for _ in range(7):
        reparse_full(data)
    reparse_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()

    tracemalloc.start()
    peak_dir = mkdtemp(prefix="adc012-bench-mem-")
    prepare_midpoint(peak_dir, data, fsync=False)
    for _ in range(7):
        checkpoint_recover_parse(peak_dir, data, midpoint)
    recover_peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()

    # ---- persistent footprint of one real-fsync durable full run --------
    footprint_dir = mkdtemp(prefix="adc012-bench-foot-")
    pipeline = DurablePipeline.create(footprint_dir, consumer=ReceiptSink(), fsync=True)
    pipeline._append_init(data)  # noqa: SLF001 (benchmark instrumentation)
    persistent_peak = directory_bytes(footprint_dir)
    for index, start in enumerate(range(0, len(data), CHUNK), start=1):
        pipeline.feed(data[start:start + CHUNK])
        persistent_peak = max(persistent_peak, directory_bytes(footprint_dir))
        pipeline.checkpoint()
        persistent_peak = max(persistent_peak, directory_bytes(footprint_dir))
    pipeline.session.finish()
    pipeline.checkpoint()
    durable_full_fsync_ms = None  # timed in a dedicated loop below
    pipeline.close()
    persistent_peak = max(persistent_peak, directory_bytes(footprint_dir))

    final_checkpoint_bytes = (footprint_dir / "checkpoint.json").stat().st_size
    journal_bytes = (footprint_dir / "journal.log").stat().st_size
    # The CLI copies the transport bytes into the work directory; account for
    # them in the persistent footprint even though the API run keeps them out.
    stream_copy_bytes = len(data)
    persistent_peak_total = persistent_peak + stream_copy_bytes

    # Time one more real-fsync full durable run for wall cost context.
    fsync_dir = mkdtemp(prefix="adc012-bench-fsync-")
    fsync_pipeline = DurablePipeline.create(fsync_dir, consumer=ReceiptSink(), fsync=True)
    fsync_start = time.perf_counter()
    fsync_receipts = fsync_pipeline.run(data, chunk_size=CHUNK, checkpoint_every=1)
    durable_full_fsync_ms = (time.perf_counter() - fsync_start) * 1000.0
    fsync_pipeline.close()
    assert fsync_receipts == expected

    speedup = reparse_ms / recover_parse_ms
    report = {
        "input_bytes": len(data),
        "messages": len(expected),
        "chunk_size": CHUNK,
        "timing_runs": runs,
        "timings_ms": {
            "reparse_full_median": round(reparse_ms, 4),
            "reparse_full_samples": [round(x, 4) for x in reparse_samples],
            "checkpoint_recover_parse_median": round(recover_parse_ms, 4),
            "checkpoint_recover_parse_samples": [round(x, 4) for x in recover_parse_samples],
            "pipeline_recover_wal_no_fsync_median": round(wal_recover_ms, 4),
            "pipeline_recover_wal_samples": [round(x, 4) for x in wal_samples],
            "reference_continuous_median": round(ref_continuous_ms, 4),
            "reference_checkpoint_restore_median": round(ref_restored_ms, 4),
            "durable_full_run_with_fsync_wall_ms": round(durable_full_fsync_ms, 4),
        },
        "persistent_bytes": {
            "reference_session_snapshot": reference_snapshot_bytes,
            "durable_midpoint_checkpoint": midpoint_checkpoint_bytes,
            "durable_final_checkpoint": final_checkpoint_bytes,
            "durable_journal_after_rotation": journal_bytes,
            "durable_stream_copy": stream_copy_bytes,
            "durable_persistent_peak_state_files": persistent_peak,
            "durable_persistent_peak_total": persistent_peak_total,
        },
        "tracemalloc_peak_bytes": {
            "reparse_full": reparse_peak,
            "checkpoint_recover_parse": recover_peak,
        },
        "comparison": {
            "recover_speedup_vs_full_reparse": round(speedup, 3),
            "recover_faster_than_reparse": bool(recover_parse_ms < reparse_ms),
            "midpoint_checkpoint_vs_reference_snapshot_ratio": round(
                midpoint_checkpoint_bytes / reference_snapshot_bytes, 3),
            "persistent_peak_total_vs_reference_snapshot_ratio": round(
                persistent_peak_total / reference_snapshot_bytes, 3),
            "persistent_peak_state_vs_reference_snapshot_ratio": round(
                persistent_peak / reference_snapshot_bytes, 3),
        },
        "correctness": {
            "recovered_ledger_matches_continuous": bool(wal_recovered == expected),
            "fsync_run_ledger_matches_continuous": bool(fsync_receipts == expected),
        },
    }
    for directory in temp_dirs:
        shutil.rmtree(directory, ignore_errors=True)
    return report


def main() -> None:
    report = measure()
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
