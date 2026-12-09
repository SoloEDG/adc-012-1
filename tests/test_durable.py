"""Tests for crash-consistent durable input / identity / acknowledgement.

Covers the guarantees from the ADC-012 Feature task:

* every byte cut of a small interleaved stream recovers the exact continuous
  receipt ledger through the durable checkpoint/WAL machinery;
* real fsynced disk stores survive an in-process simulated hard interruption
  at BOTH first-message points (after-deliver / after-ack) across chunk sizes;
* a real black-box ``python -m adc012.durable verify`` run kills child
  processes with ``os._exit`` at both points and recovers identical ledgers;
* cancelling one channel across a crash does not disturb other channels'
  pending/assembled messages;
* repeated recovery never duplicates identities;
* ``bench_durable`` reports recovery faster than a full re-parse and a
  persistent footprint comparable to the ``bench_session`` snapshot reference.
"""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from adc012.consumer import ReceiptSink, drain
from adc012.durable import (
    CRASH_EXIT_CODE,
    DurableCrash,
    DurablePipeline,
    MemoryStore,
    demo_stream,
    load_receipt_ledger,
)
from adc012.protocol_v2 import CANCEL, END, OPEN, FrameV2, encode
from adc012.session import Session

CHUNK = 31


def continuous_receipts(data: bytes):
    """Canonical uninterrupted reference: baseline Session + ReceiptSink."""
    session = Session()
    for offset in range(0, len(data), CHUNK):
        session.feed(data[offset:offset + CHUNK])
    session.finish()
    sink = ReceiptSink()
    drain(session, sink)
    return sink.receipts


SMALL_STREAM = b"".join(map(encode, (
    FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
    FrameV2(1, 1, 0, 0, b"partial"),
    FrameV2(2, 1, 0, END, b"ready"),
    FrameV2(1, 1, 1, END, b"-done"),
)))

ISOLATION_STREAM = b"".join(map(encode, (
    FrameV2(1, 1, 0, OPEN),
    FrameV2(2, 1, 0, OPEN),
    FrameV2(3, 1, 0, OPEN),
    # First completed message in stream order -> the crash identity.
    FrameV2(2, 1, 0, END, b"two-first"),
    # Channel 1 and 3 hold partial messages while channel 1 is cancelled.
    FrameV2(1, 1, 0, 0, b"one-part-"),
    FrameV2(3, 1, 0, 0, b"three-part-"),
    FrameV2(1, 1, 1, CANCEL),
    # Channel 1 reopens under a new epoch and completes there.
    FrameV2(1, 2, 0, OPEN),
    FrameV2(1, 2, 0, END, b"reborn-one"),
    # Channel 3's partial survives the neighbour's cancel and completes.
    FrameV2(3, 1, 1, END, b"done"),
    # Channel 2 keeps receiving after the cancel and completes another msg.
    FrameV2(2, 1, 1, 0, b"two-later-"),
    FrameV2(2, 1, 2, END, b"x"),
)))

ISOLATION_EXPECTED = [
    ((2, 1, 0), b"two-first"),
    ((1, 2, 0), b"reborn-one"),
    ((3, 1, 0), b"three-part-done"),
    ((2, 1, 1), b"two-later-x"),
]


class EveryByteCutDurableCheckpointTest(unittest.TestCase):
    """Every transport byte cut: checkpoint at the cut, restart, continue."""

    def test_every_byte_cut_matches_continuous_ledger(self):
        expected = continuous_receipts(SMALL_STREAM)
        self.assertEqual(
            [payload for _, payload in expected],
            [b"ready", b"partial-done"])
        for cut in range(len(SMALL_STREAM) + 1):
            store = MemoryStore()
            first = DurablePipeline(store, consumer=ReceiptSink())
            first.feed(SMALL_STREAM[:cut])
            first.checkpoint()
            # Simulate a brand-new process reopening the same durable store.
            second = DurablePipeline(store, consumer=ReceiptSink())
            second.feed(SMALL_STREAM[cut:])
            second.finish()
            self.assertEqual(second.receipts(), expected, f"cut={cut}")
            self.assertEqual(
                len({identity for identity, _ in second.receipts()}),
                len(second.receipts()), f"duplicate identity at cut={cut}")


class DiskCrashRecoveryTest(unittest.TestCase):
    """Real fsynced work directories with an in-process simulated hard kill."""

    def _crash_then_recover(self, data, point, chunk_size):
        workdir = Path(tempfile.mkdtemp(prefix="adc012-durable-test-"))
        crashed = DurablePipeline.create(workdir, consumer=ReceiptSink(), crash=point)
        with self.assertRaises(DurableCrash) as caught:
            crashed.run(data, chunk_size=chunk_size, checkpoint_every=1)
        crash = caught.exception
        self.assertEqual(crash.point, point)
        self.assertEqual(crash.identity, (1, 1, 0))
        crashed.close()

        recovered = DurablePipeline.open(workdir, consumer=ReceiptSink())
        receipts = recovered.resume(data, chunk_size=chunk_size,
                                    checkpoint_every=32)
        recovered.close()
        return receipts, crash.identity, workdir

    def test_both_kill_points_and_chunk_sizes(self):
        data = demo_stream()
        expected = continuous_receipts(data)
        self.assertEqual(len(expected), 400)
        for point in ("after-deliver", "after-ack"):
            for chunk_size in (1, 7, CHUNK):
                with self.subTest(point=point, chunk_size=chunk_size):
                    receipts, crash_identity, workdir = self._crash_then_recover(
                        data, point, chunk_size)
                    self.assertEqual(crash_identity, (1, 1, 0))
                    self.assertEqual(receipts, expected)
                    identities = [identity for identity, _ in receipts]
                    self.assertEqual(len(identities), 400)
                    self.assertEqual(len(set(identities)), 400)
                    # The durable receipt file written by the CLI-style path
                    # is parseable and carries the same ledger.
                    ledger_path = workdir / "receipts.final.json"
                    # (API path does not write the file; write it like the CLI)
                    from adc012.durable import write_receipt_ledger
                    write_receipt_ledger(workdir, receipts)
                    self.assertEqual(load_receipt_ledger(ledger_path), expected)

    def test_repeated_recovery_is_idempotent(self):
        data = demo_stream()
        expected = continuous_receipts(data)
        receipts, _, workdir = self._crash_then_recover(data, "after-deliver", CHUNK)
        self.assertEqual(receipts, expected)
        again = DurablePipeline.open(workdir, consumer=ReceiptSink())
        second_pass = again.resume(data, chunk_size=CHUNK, checkpoint_every=64)
        again.close()
        self.assertEqual(second_pass, expected)


class ChannelIsolationAcrossCrashTest(unittest.TestCase):
    def test_cancel_one_channel_preserves_others_after_restart(self):
        for point in ("after-deliver", "after-ack"):
            for chunk_size in (1, 13):
                with self.subTest(point=point, chunk_size=chunk_size):
                    workdir = Path(tempfile.mkdtemp(prefix="adc012-isolate-"))
                    crashed = DurablePipeline.create(
                        workdir, consumer=ReceiptSink(), crash=point)
                    with self.assertRaises(DurableCrash) as caught:
                        crashed.run(ISOLATION_STREAM, chunk_size=chunk_size,
                                    checkpoint_every=1)
                    self.assertEqual(caught.exception.identity, (2, 1, 0))
                    crashed.close()

                    recovered = DurablePipeline.open(workdir, consumer=ReceiptSink())
                    receipts = recovered.resume(
                        ISOLATION_STREAM, chunk_size=chunk_size, checkpoint_every=8)
                    recovered.close()

                    self.assertEqual(receipts, ISOLATION_EXPECTED)
                    identities = {identity for identity, _ in receipts}
                    # Cancelled channel-1 epoch-1 message never became a receipt.
                    self.assertNotIn((1, 1, 0), identities)
                    # The cancelled channel's new epoch and the neighbours survive.
                    self.assertIn((1, 2, 0), identities)
                    self.assertIn((2, 1, 0), identities)
                    self.assertIn((2, 1, 1), identities)
                    self.assertIn((3, 1, 0), identities)


class SubprocessCliVerificationTest(unittest.TestCase):
    """Black-box cross-process proof: the CLI itself runs the kill procedure."""

    def test_cli_verify_hard_kills_both_points_and_recovers(self):
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["PYTHONIOENCODING"] = "utf-8"
        proc = subprocess.run(
            [sys.executable, "-m", "adc012.durable", "verify", "--chunk", "31"],
            cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=300)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr[-3000:])
        report = json.loads(proc.stdout)
        self.assertTrue(report["identical_to_continuous"])
        self.assertEqual(report["messages"], 400)
        for point in ("after-deliver", "after-ack"):
            scenario = report["scenarios"][point]
            self.assertEqual(scenario["crash_returncode"], CRASH_EXIT_CODE)
            self.assertTrue(scenario["crash_killed_hard"])
            self.assertEqual(scenario["recover_returncode"], 0)
            self.assertEqual(scenario["receipts"], 400)
            self.assertEqual(scenario["unique_identities"], 400)
            self.assertTrue(scenario["identical_to_continuous"])
            self.assertTrue(scenario["no_duplicate_identity"])
            self.assertTrue(scenario["ok"])

    def test_cli_run_then_recover_small_stream_files(self):
        with tempfile.TemporaryDirectory(prefix="adc012-cli-") as tmp:
            base = Path(tmp)
            stream = base / "stream.bin"
            stream.write_bytes(SMALL_STREAM)
            workdir = base / "wd"
            env = dict(os.environ)
            env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
            crashed = subprocess.run(
                [sys.executable, "-m", "adc012.durable", "run",
                 "--workdir", str(workdir), "--stream", str(stream),
                 "--chunk", "5", "--crash", "after-deliver"],
                cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(crashed.returncode, CRASH_EXIT_CODE, crashed.stderr)
            self.assertTrue((workdir / "journal.log").exists())
            self.assertTrue((workdir / "checkpoint.json").exists())

            recovered = subprocess.run(
                [sys.executable, "-m", "adc012.durable", "recover",
                 "--workdir", str(workdir), "--chunk", "5"],
                cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(recovered.returncode, 0, recovered.stderr)
            ledger = load_receipt_ledger(workdir / "receipts.final.json")
            self.assertEqual(ledger, continuous_receipts(SMALL_STREAM))


class BenchmarkComparisonTest(unittest.TestCase):
    def test_bench_reports_speedup_and_peak_against_snapshot_reference(self):
        import bench_durable as bench
        report = bench.measure(runs=5)
        comparison = report["comparison"]
        self.assertTrue(comparison["recover_faster_than_reparse"], comparison)
        self.assertGreater(comparison["recover_speedup_vs_full_reparse"], 1.1)
        self.assertTrue(report["correctness"]["recovered_ledger_matches_continuous"])
        self.assertTrue(report["correctness"]["fsync_run_ledger_matches_continuous"])

        persistent = report["persistent_bytes"]
        # The existing bench_session midpoint snapshot on this fixture is 28307 B.
        self.assertEqual(persistent["reference_session_snapshot"], 28307)
        self.assertGreater(persistent["durable_persistent_peak_state_files"], 0)
        self.assertGreater(persistent["durable_persistent_peak_total"],
                           persistent["durable_persistent_peak_state_files"])
        # The durable midpoint checkpoint stays in the same size class as the
        # plain session snapshot (transaction WAL is rotated/compacted).
        self.assertLess(
            persistent["durable_midpoint_checkpoint"],
            persistent["reference_session_snapshot"] * 1.5)
        self.assertGreater(
            comparison["persistent_peak_total_vs_reference_snapshot_ratio"], 0)


if __name__ == "__main__":
    unittest.main()
