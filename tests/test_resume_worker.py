from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import unittest
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / "resume_worker.py"
INCOMPLETE_SUFFIX = ".db17a80e.incomplete"
TEST_ROOT = ROOT / ".test-data"


def fixture_bytes(size: int, salt: int = 0) -> bytes:
    return bytes(((index * 31 + salt * 17 + 7) % 256) for index in range(size))


class RangeServer:
    def __init__(self, payload: bytes):
        self.payload = payload
        self.requests: list[tuple[int, int]] = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_GET(self):
                match = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
                if self.path != "/model.safetensors" or match is None:
                    self.send_error(400)
                    return
                start, end = int(match.group(1)), int(match.group(2))
                if start < 0 or end < start or end >= len(outer.payload):
                    self.send_error(416)
                    return
                with outer.lock:
                    outer.requests.append((start, end))
                data = outer.payload[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(outer.payload)}")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def url(self) -> str:
        host, port = self.server.server_address
        return f"http://{host}:{port}/model.safetensors"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_exc):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class WorkerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        TEST_ROOT.mkdir(exist_ok=True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(TEST_ROOT, ignore_errors=True)

    def setUp(self):
        self.base = TEST_ROOT / f"case-{uuid.uuid4().hex}"
        self.addCleanup(shutil.rmtree, self.base, True)
        self.base.mkdir(parents=True)
        self.repo = self.base / "repo"
        (self.repo / "blobs").mkdir(parents=True)
        (self.repo / "snapshots" / "snap-1").mkdir(parents=True)
        self.blobs = self.repo / "blobs"
        self.snapshot = self.repo / "snapshots" / "snap-1" / "model.safetensors"
        self.state = self.base / "state" / "state.json"

    def run_worker(self, args: list[str]) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(WORKER), *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=40,
        )

    def args(
        self,
        url: str,
        expected_size: int,
        expected_sha: str,
        chunk_bytes: int,
        *,
        incomplete: Path,
        workers: int = 3,
        max_retries: int = 1,
    ) -> list[str]:
        return [
            "--repo-dir",
            str(self.repo),
            "--url",
            url,
            "--expected-size",
            str(expected_size),
            "--expected-sha256",
            expected_sha,
            "--incomplete",
            str(incomplete),
            "--state-file",
            str(self.state),
            "--workers",
            str(workers),
            "--chunk-bytes",
            str(chunk_bytes),
            "--max-retries",
            str(max_retries),
        ]

    def test_parallel_resume_verifies_promotes_and_links_snapshot(self):
        payload = fixture_bytes(1_100_000)
        sha = hashlib.sha256(payload).hexdigest()
        seed = 300_000
        incomplete = self.blobs / (sha + INCOMPLETE_SUFFIX)
        incomplete.write_bytes(payload[:seed])

        with RangeServer(payload) as server:
            result = self.run_worker(
                self.args(server.url, len(payload), sha, 262_144, incomplete=incomplete)
            )

        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        final = self.blobs / sha
        self.assertEqual(final.read_bytes(), payload)
        self.assertEqual(self.snapshot.read_bytes(), payload)
        self.assertTrue(os.path.samefile(final, self.snapshot))
        self.assertFalse(incomplete.exists())
        self.assertTrue(server.requests)
        self.assertTrue(all(start >= seed for start, _end in server.requests))
        state = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(state["status"], "completed")
        self.assertTrue(state["sha256_ok"])
        self.assertEqual(state["sha256"], sha)
        self.assertIsNone(state["resume_state"])

    def test_checksum_failure_does_not_promote(self):
        payload = fixture_bytes(900_000, salt=1)
        sha = hashlib.sha256(payload).hexdigest()
        incomplete = self.blobs / (sha + INCOMPLETE_SUFFIX)
        corrupt_prefix = fixture_bytes(120_000, salt=99)
        incomplete.write_bytes(corrupt_prefix)

        with RangeServer(payload) as server:
            result = self.run_worker(
                self.args(server.url, len(payload), sha, 262_144, incomplete=incomplete)
            )

        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("sha256_mismatch", result.stderr)
        self.assertFalse((self.blobs / sha).exists())
        self.assertFalse(self.snapshot.exists())
        self.assertTrue(incomplete.exists())
        state = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(state["status"], "failed")
        self.assertIn("sha256_mismatch", state["error"])
        self.assertFalse(state["sha256_ok"])

    def test_checkpoint_skips_completed_out_of_order_chunk(self):
        payload = fixture_bytes(2_200_000, salt=2)
        sha = hashlib.sha256(payload).hexdigest()
        chunk = 300_000
        base = 250_000
        incomplete = self.blobs / (sha + INCOMPLETE_SUFFIX)
        # The file is already extended with sparse zeroes. A worker must use the
        # recorded chunk bitmap, not stat().st_size, to decide what is done.
        with open(incomplete, "wb") as handle:
            handle.truncate(len(payload))
            handle.seek(0)
            handle.write(payload[:base])
            done_index = 1
            start = base + done_index * chunk
            handle.seek(start)
            handle.write(payload[start : start + chunk])
        self.state.parent.mkdir(parents=True, exist_ok=True)
        self.state.write_text(
            json.dumps(
                {
                    "status": "failed",
                    "expected_size": len(payload),
                    "expected_sha256": sha,
                    "incomplete_path": str(incomplete),
                    "resume_state": {
                        "base_size": base,
                        "chunk_bytes": chunk,
                        "done": [done_index],
                    },
                }
            ),
            encoding="utf-8",
        )
        done_range = (start, start + chunk - 1)

        with RangeServer(payload) as server:
            result = self.run_worker(
                self.args(
                    server.url,
                    len(payload),
                    sha,
                    chunk,
                    incomplete=incomplete,
                    workers=4,
                )
            )

        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertIn("1/7 chunks already checkpointed", result.stdout)
        self.assertNotIn(done_range, server.requests)
        for start, end in server.requests:
            self.assertFalse(start <= done_range[0] and end >= done_range[1])
        self.assertEqual((self.blobs / sha).read_bytes(), payload)
        state = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(state["status"], "completed")
        self.assertTrue(state["sha256_ok"])

    def test_existing_final_blob_is_verified_without_network_and_snapshot_is_repaired(self):
        payload = fixture_bytes(700_000, salt=3)
        sha = hashlib.sha256(payload).hexdigest()
        final = self.blobs / sha
        final.write_bytes(payload)
        self.assertFalse(self.snapshot.exists())

        with RangeServer(payload) as server:
            first = self.run_worker(self.args(server.url, len(payload), sha, 262_144, incomplete=self.blobs / (sha + INCOMPLETE_SUFFIX)))
            second = self.run_worker(self.args(server.url, len(payload), sha, 262_144, incomplete=self.blobs / (sha + INCOMPLETE_SUFFIX)))
            self.assertEqual(server.requests, [])

        self.assertEqual(first.returncode, 0, first.stderr + first.stdout)
        self.assertEqual(second.returncode, 0, second.stderr + second.stdout)
        self.assertEqual(self.snapshot.read_bytes(), payload)
        self.assertTrue(os.path.samefile(final, self.snapshot))
        state = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(state["status"], "completed")
        self.assertTrue(state["sha256_ok"])

    def test_corrupt_existing_final_is_not_reported_ready_or_overwritten(self):
        payload = fixture_bytes(600_000, salt=4)
        sha = hashlib.sha256(payload).hexdigest()
        final = self.blobs / sha
        corrupt = fixture_bytes(len(payload), salt=44)
        final.write_bytes(corrupt)

        with RangeServer(payload) as server:
            result = self.run_worker(
                self.args(server.url, len(payload), sha, 262_144, incomplete=self.blobs / (sha + INCOMPLETE_SUFFIX))
            )

        self.assertEqual(result.returncode, 1)
        self.assertIn("sha256_mismatch", result.stderr)
        self.assertEqual(final.read_bytes(), corrupt)
        self.assertFalse(self.snapshot.exists())
        self.assertEqual(server.requests, [])
        state = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(state["status"], "failed")


if __name__ == "__main__":
    unittest.main()
