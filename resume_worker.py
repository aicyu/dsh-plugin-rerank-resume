#!/usr/bin/env python3
"""Resumable parallel HTTP Range downloader for BAAI/bge-reranker-base.

Derived from the workspace's resume_rerank.py.  The original script resumes from
the incomplete file's size.  That is safe for the initial contiguous Hugging
Face prefix, but a later interruption can leave a sparse file with holes while
its size already covers later chunks.  This worker records completed chunk
indices in the state file, fsyncs each chunk before checkpointing it, and only
skips chunks recorded there.  It still verifies the complete SHA-256 before
promoting the blob or linking it into the snapshot.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import hashlib
import json
import os
import shutil
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


DEFAULT_URL = "https://hf-mirror.com/BAAI/bge-reranker-base/resolve/main/model.safetensors"
DEFAULT_EXPECTED_SIZE = 1112206140
DEFAULT_EXPECTED_SHA = "ced967c45fd1902eb92716c9ceeca7c95a936770ea9db611f5a841b926e33fbd"
DEFAULT_REPO = Path(
    r"D:\kb-rag-data\models\huggingface\hub\models--BAAI--bge-reranker-base"
)
DEFAULT_INCOMPLETE_SUFFIX = ".db17a80e.incomplete"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def atomic_write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        with open(temp, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        for attempt in range(5):
            try:
                os.replace(temp, path)
                break
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.02 * (attempt + 1))
    finally:
        try:
            if temp.exists():
                temp.unlink()
        except OSError:
            pass


def read_previous_state(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def snapshot_directory(repo: Path) -> Path:
    snapshots = sorted(item for item in (repo / "snapshots").glob("*") if item.is_dir())
    if not snapshots:
        raise RuntimeError(f"no snapshot directory under {repo / 'snapshots'}")
    return snapshots[0]


def ensure_snapshot_weight(final_blob: Path, snapshot: Path) -> Path:
    """Atomically place a verified blob at the snapshot's weight path."""
    snapshot.mkdir(parents=True, exist_ok=True)
    weight = snapshot / "model.safetensors"
    try:
        if weight.exists() and os.path.samefile(final_blob, weight):
            return weight
    except OSError:
        pass

    temp = weight.with_name(f".model.safetensors.{os.getpid()}.tmp")
    try:
        try:
            os.link(final_blob, temp)
        except OSError:
            shutil.copy2(final_blob, temp)
        os.replace(temp, weight)
    finally:
        try:
            if temp.exists():
                temp.unlink()
        except OSError:
            pass
    return weight


def fetch_range(url: str, start: int, end: int) -> bytes:
    """Fetch bytes [start, end] inclusive; return exactly the requested bytes."""
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "dsh-rerank-resume/1.0",
            "Range": f"bytes={start}-{end}",
            "Accept-Encoding": "identity",
        },
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        if response.status != 206:
            raise RuntimeError(f"expected HTTP 206, got {response.status}")
        content_range = response.headers.get("Content-Range")
        if content_range and not content_range.lower().startswith(
            f"bytes {start}-{end}/"
        ):
            raise RuntimeError(
                f"unexpected Content-Range {content_range!r} for bytes {start}-{end}"
            )
        data = response.read()
    wanted = end - start + 1
    if len(data) != wanted:
        raise RuntimeError(f"short read {len(data)} != {wanted}")
    return data


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-dir", type=Path, default=DEFAULT_REPO)
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--expected-size", type=int, default=DEFAULT_EXPECTED_SIZE)
    parser.add_argument("--expected-sha256", default=DEFAULT_EXPECTED_SHA)
    parser.add_argument("--incomplete", type=Path, default=None)
    parser.add_argument("--state-file", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--chunk-bytes", type=int, default=4 * 1024 * 1024)
    parser.add_argument("--max-retries", type=int, default=6)
    args = parser.parse_args(argv)
    if args.expected_size <= 0:
        parser.error("--expected-size must be positive")
    if args.chunk_bytes <= 0:
        parser.error("--chunk-bytes must be positive")
    if args.workers <= 0:
        parser.error("--workers must be positive")
    if args.max_retries <= 0:
        parser.error("--max-retries must be positive")
    args.expected_sha256 = args.expected_sha256.lower()
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo = args.repo_dir
    blobs = repo / "blobs"
    expected_sha = args.expected_sha256
    expected_size = args.expected_size
    final_blob = blobs / expected_sha
    incomplete = args.incomplete or (blobs / (expected_sha + DEFAULT_INCOMPLETE_SUFFIX))
    state_file = args.state_file
    previous = read_previous_state(state_file)
    started_wall = utc_now()
    started_monotonic = time.monotonic()

    state = {
        "schema": 1,
        "status": "starting",
        "pid": os.getpid(),
        "started_at": started_wall,
        "updated_at": started_wall,
        "finished_at": None,
        "model": "BAAI/bge-reranker-base",
        "file": "model.safetensors",
        "source": args.url,
        "repo_dir": str(repo),
        "blob_path": str(final_blob),
        "snapshot_path": None,
        "incomplete_path": str(incomplete),
        "expected_size": expected_size,
        "expected_sha256": expected_sha,
        "sha256": None,
        "sha256_ok": None,
        "workers": args.workers,
        "chunk_bytes": args.chunk_bytes,
        "base_bytes": 0,
        "session_bytes": 0,
        "done_bytes": 0,
        "chunks_done": 0,
        "chunks_total": 0,
        "elapsed_s": 0.0,
        "bytes_per_s": 0.0,
        "error": None,
        "resume_state": None,
    }
    state_lock = threading.Lock()

    def publish(**fields) -> None:
        with state_lock:
            state.update(fields)
            state["updated_at"] = utc_now()
            state["elapsed_s"] = round(time.monotonic() - started_monotonic, 3)
            state["bytes_per_s"] = round(
                state.get("session_bytes", 0)
                / 1048576
                / max(0.001, state["elapsed_s"]),
                3,
            )
            atomic_write_json(state_file, state)

    def fail(message: str) -> int:
        publish(
            status="failed",
            error=message,
            finished_at=utc_now(),
        )
        print(f"[rerank-resume] {message}", file=sys.stderr, flush=True)
        return 1

    try:
        publish(status="starting")
        snapshot = snapshot_directory(repo)
        state["snapshot_path"] = str(snapshot / "model.safetensors")

        # A previously promoted blob is hashed again; a same-sized but corrupt
        # file must never be reported as ready.
        if final_blob.is_file():
            size = final_blob.stat().st_size
            if size != expected_size:
                return fail(
                    f"final blob size mismatch: {size} != {expected_size}; refusing to replace it"
                )
            publish(status="verifying", phase="verify-final")
            print("[rerank-resume] verifying existing final blob...", flush=True)
            digest = sha256_file(final_blob)
            if digest != expected_sha:
                return fail(
                    f"sha256_mismatch: final blob is {digest}, expected {expected_sha}; not promoting"
                )
            publish(
                status="promoting",
                phase="ensure-snapshot",
                sha256=digest,
                sha256_ok=True,
                done_bytes=expected_size,
                chunks_done=0,
                chunks_total=0,
            )
            weight = ensure_snapshot_weight(final_blob, snapshot)
            final_mtime_ms = final_blob.stat().st_mtime * 1000
            publish(
                status="completed",
                phase="complete",
                snapshot_path=str(weight),
                done_bytes=expected_size,
                sha256=digest,
                sha256_ok=True,
                final_mtime_ms=final_mtime_ms,
                resume_state=None,
                finished_at=utc_now(),
            )
            print(f"[rerank-resume] already complete and verified: {final_blob}", flush=True)
            return 0

        if not incomplete.is_file():
            return fail(f"incomplete_missing: {incomplete}")
        current_size = incomplete.stat().st_size
        if current_size > expected_size:
            return fail(
                f"incomplete_size_invalid: {current_size} > {expected_size}; refusing to continue"
            )

        # Trust a checkpoint only when it describes this exact file layout and
        # every recorded chunk is still present in the file.
        resume = previous.get("resume_state") if isinstance(previous, dict) else None
        resume_valid = (
            isinstance(resume, dict)
            and previous.get("expected_size") == expected_size
            and previous.get("expected_sha256") == expected_sha
            and previous.get("incomplete_path") == str(incomplete)
            and resume.get("chunk_bytes") == args.chunk_bytes
            and isinstance(resume.get("base_size"), int)
            and 0 <= resume["base_size"] <= expected_size
            and isinstance(resume.get("done"), list)
        )
        done: set[int] = set()
        base_size = current_size
        if resume_valid and current_size < resume["base_size"]:
            resume_valid = False
        if resume_valid:
            candidate_base = resume["base_size"]
            total_for_candidate = (
                (expected_size - candidate_base + args.chunk_bytes - 1) // args.chunk_bytes
            )
            candidate_done: set[int] = set()
            valid_done = True
            for value in resume["done"]:
                if (
                    not isinstance(value, int)
                    or isinstance(value, bool)
                    or not (0 <= value < total_for_candidate)
                ):
                    valid_done = False
                    break
                end = min(
                    expected_size,
                    candidate_base + (value + 1) * args.chunk_bytes,
                )
                if current_size < end:
                    valid_done = False
                    break
                candidate_done.add(value)
            if valid_done:
                base_size = candidate_base
                done = candidate_done

        # Without a trusted checkpoint, preserve the original script's
        # behavior: treat the current file size as the contiguous HF prefix.
        if base_size == expected_size:
            total_chunks = 0
        else:
            total_chunks = (
                expected_size - base_size + args.chunk_bytes - 1
            ) // args.chunk_bytes
        bytes_done = base_size + sum(
            min(expected_size, base_size + (index + 1) * args.chunk_bytes)
            - (base_size + index * args.chunk_bytes)
            for index in done
        )
        resume_state = {
            "base_size": base_size,
            "chunk_bytes": args.chunk_bytes,
            "done": sorted(done),
        }
        publish(
            status="downloading",
            phase="download",
            base_bytes=base_size,
            done_bytes=bytes_done,
            chunks_done=len(done),
            chunks_total=total_chunks,
            resume_state=resume_state,
        )
        pending = [index for index in range(total_chunks) if index not in done]
        print(
            f"[rerank-resume] starting from {base_size}/{expected_size}; "
            f"{len(done)}/{total_chunks} chunks already checkpointed, "
            f"{len(pending)} to fetch with {args.workers} workers",
            flush=True,
        )

        cancel = threading.Event()

        def fetch_and_store(index: int) -> None:
            if cancel.is_set():
                raise RuntimeError("cancelled after another chunk failed")
            start = base_size + index * args.chunk_bytes
            end = min(expected_size, start + args.chunk_bytes) - 1
            wanted = end - start + 1
            last_error: Exception | None = None
            for attempt in range(args.max_retries):
                if cancel.is_set():
                    raise RuntimeError("cancelled after another chunk failed")
                try:
                    data = fetch_range(args.url, start, end)
                    with open(incomplete, "r+b") as handle:
                        handle.seek(start)
                        handle.write(data)
                        handle.flush()
                        os.fsync(handle.fileno())
                    with state_lock:
                        if index in done:
                            return
                        done.add(index)
                        state["session_bytes"] = state.get("session_bytes", 0) + wanted
                        state["done_bytes"] = state.get("done_bytes", 0) + wanted
                        state["chunks_done"] = len(done)
                        state["resume_state"] = {
                            "base_size": base_size,
                            "chunk_bytes": args.chunk_bytes,
                            "done": sorted(done),
                        }
                        state["updated_at"] = utc_now()
                        state["elapsed_s"] = round(
                            time.monotonic() - started_monotonic, 3
                        )
                        state["bytes_per_s"] = round(
                            state["session_bytes"] / 1048576 / max(0.001, state["elapsed_s"]),
                            3,
                        )
                        atomic_write_json(state_file, state)
                        if len(done) % 5 == 0 or len(done) == total_chunks:
                            print(
                                f"[{len(done)}/{total_chunks}] "
                                f"{state['done_bytes']}/{expected_size} bytes "
                                f"({state['bytes_per_s']:.2f} MiB/s), "
                                f"elapsed {state['elapsed_s']:.0f}s",
                                flush=True,
                            )
                    return
                except Exception as error:  # noqa: BLE001 - retry any network/IO error
                    last_error = error
                    if attempt + 1 < args.max_retries:
                        time.sleep(min(2 * (attempt + 1), 10))
            raise RuntimeError(
                f"chunk {index} ({start}-{end}) failed after {args.max_retries} attempts: {last_error}"
            )

        if pending:
            executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=min(args.workers, len(pending))
            )
            futures = [executor.submit(fetch_and_store, index) for index in pending]
            try:
                for future in concurrent.futures.as_completed(futures):
                    future.result()
            except Exception:
                cancel.set()
                for future in futures:
                    future.cancel()
                raise
            finally:
                executor.shutdown(wait=True, cancel_futures=True)

        if incomplete.stat().st_size != expected_size:
            return fail(
                f"size_mismatch_after_download: {incomplete.stat().st_size} != {expected_size}"
            )

        publish(status="verifying", phase="verify-incomplete")
        print("[rerank-resume] verifying sha256...", flush=True)
        digest = sha256_file(incomplete)
        if digest != expected_sha:
            return fail(
                f"sha256_mismatch: downloaded file is {digest}, expected {expected_sha}; not promoting"
            )

        publish(
            status="promoting",
            phase="promote",
            sha256=digest,
            sha256_ok=True,
            done_bytes=expected_size,
            chunks_done=total_chunks,
        )
        os.replace(incomplete, final_blob)
        print(f"[rerank-resume] promoted blob -> {final_blob}", flush=True)
        weight = ensure_snapshot_weight(final_blob, snapshot)
        print(f"[rerank-resume] snapshot weight -> {weight}", flush=True)

        # Keep the original script's conservative cleanup: only zero-byte
        # stale incomplete files are removed. Other partials are left intact.
        for stale in blobs.glob(expected_sha + ".*.incomplete"):
            try:
                if stale.is_file() and stale.stat().st_size == 0:
                    stale.unlink()
                    print(f"[rerank-resume] removed stale empty incomplete: {stale.name}", flush=True)
            except OSError:
                pass

        final_mtime_ms = final_blob.stat().st_mtime * 1000
        publish(
            status="completed",
            phase="complete",
            snapshot_path=str(weight),
            sha256=digest,
            sha256_ok=True,
            final_mtime_ms=final_mtime_ms,
            resume_state=None,
            finished_at=utc_now(),
        )
        print("[rerank-resume] complete; sha256 matched and snapshot is ready", flush=True)
        return 0
    except Exception as error:  # noqa: BLE001 - persist a diagnosable failed state
        return fail(f"worker_error: {type(error).__name__}: {error}")


if __name__ == "__main__":
    sys.exit(main())
