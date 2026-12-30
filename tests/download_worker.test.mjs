import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { createServer } from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { pathsForJob, runJob } from '../download_worker.mjs';

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const TEST_ROOT = join(ROOT, '.download-test-data');

test.before(() => mkdirSync(TEST_ROOT, { recursive: true }));
test.after(() => rmSync(TEST_ROOT, { recursive: true, force: true }));

function makePayload(length) {
  const payload = Buffer.alloc(length);
  for (let index = 0; index < length; index += 1) payload[index] = (index * 73 + 19) % 251;
  return payload;
}

function sha256(payload) {
  return createHash('sha256').update(payload).digest('hex');
}

function makeCase(name) {
  const base = join(TEST_ROOT, `${name}-${Date.now()}-${Math.random().toString(16).slice(2)}`);
  return { base, stateDir: join(base, 'state'), destination: join(base, 'out', 'file.bin') };
}

async function listen(server) {
  await new Promise((resolvePromise) => server.listen(0, '127.0.0.1', resolvePromise));
  return `http://127.0.0.1:${server.address().port}`;
}

async function close(server) {
  server.closeAllConnections?.();
  await new Promise((resolvePromise) => server.close(resolvePromise));
}

function parseRange(header) {
  const match = /^bytes=(\d+)-(\d+)$/.exec(header || '');
  return match ? { start: Number(match[1]), end: Number(match[2]) } : null;
}

const sleep = (milliseconds) => new Promise((resolvePromise) => setTimeout(resolvePromise, milliseconds));

test('range origin downloads concurrently, fsyncs chunks, verifies SHA-256 and promotes', async () => {
  const c = makeCase('range');
  const payload = makePayload(256 * 1024);
  const etag = '"range-fixture-v1"';
  let active = 0;
  let maxActive = 0;
  const requests = [];
  const server = createServer((request, response) => {
    const range = parseRange(request.headers.range);
    if (!range) {
      response.writeHead(200, { 'Content-Length': payload.length, ETag: etag }).end(payload);
      return;
    }
    requests.push(range);
    const { start, end } = range;
    const data = payload.subarray(start, end + 1);
    if (start !== 0 || end !== 0) {
      active += 1;
      maxActive = Math.max(maxActive, active);
    }
    response.writeHead(206, {
      'Content-Type': 'application/octet-stream',
      'Content-Range': `bytes ${start}-${end}/${payload.length}`,
      'Content-Length': data.length,
      ETag: etag,
    });
    const finish = () => {
      if (start !== 0 || end !== 0) active -= 1;
    };
    response.on('close', finish);
    const middle = Math.max(1, Math.floor(data.length / 2));
    response.write(data.subarray(0, middle));
    setTimeout(() => {
      if (!response.destroyed) response.end(data.subarray(middle));
    }, 20);
  });
  const origin = await listen(server);
  try {
    const final = await runJob({
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 4, chunkBytes: 8192, maxRetries: 2, retryBaseMs: 10, sha256: sha256(payload),
    });
    assert.equal(final.status, 'completed', final.error);
    assert.equal(final.mode, 'ranged');
    assert.equal(final.resumable, true);
    assert.equal(final.actualSha256, sha256(payload));
    assert.equal(final.totalBytes, payload.length);
    assert.equal(final.completedBytes, payload.length);
    assert.equal(final.chunksDone, 32);
    assert.equal(final.completed.length, 32);
    assert.equal(final.error, null);
    assert.equal(final.pid, null);
    assert.deepEqual(readFileSync(c.destination), payload);
    assert.ok(maxActive >= 2, `expected overlapping chunk requests, saw ${maxActive}`);
    assert.equal(requests.filter(({ start, end }) => start === 0 && end === 0).length, 1);
    const paths = pathsForJob(c.stateDir, c.destination);
    assert.equal(existsSync(paths.partPath), false);
    assert.equal(existsSync(paths.lockPath), false);
  } finally {
    await close(server);
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('a failed ranged job resumes only missing blocks and never refetches completed chunks', async () => {
  const c = makeCase('resume');
  const payload = makePayload(32 * 1024);
  const etag = '"resume-fixture-v1"';
  let failTail = true;
  let starts = [];
  const server = createServer((request, response) => {
    const range = parseRange(request.headers.range);
    if (!range) {
      response.writeHead(200, { 'Content-Length': payload.length, ETag: etag }).end(payload);
      return;
    }
    if (range.start === 0 && range.end === 0) {
      response.writeHead(206, { 'Content-Range': `bytes 0-0/${payload.length}`, 'Content-Length': 1, ETag: etag });
      response.end(payload.subarray(0, 1));
      return;
    }
    starts.push(range.start);
    if (failTail && range.start >= 8192) {
      response.writeHead(503, { 'Content-Length': 0 }).end();
      return;
    }
    const data = payload.subarray(range.start, range.end + 1);
    response.writeHead(206, {
      'Content-Range': `bytes ${range.start}-${range.end}/${payload.length}`,
      'Content-Length': data.length, ETag: etag,
    });
    response.end(data);
  });
  const origin = await listen(server);
  try {
    const first = await runJob({
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 2, chunkBytes: 4096, maxRetries: 0, retryBaseMs: 10, sha256: sha256(payload),
    });
    assert.equal(first.status, 'failed');
    assert.equal(first.errorCode, 'http_503');
    assert.deepEqual(first.completed, [0, 1]);
    assert.equal(first.completedBytes, 8192);
    assert.equal(existsSync(c.destination), false);

    failTail = false;
    starts = [];
    const second = await runJob({
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 2, chunkBytes: 4096, maxRetries: 1, retryBaseMs: 10, sha256: sha256(payload),
    });
    assert.equal(second.status, 'completed', second.error);
    assert.equal(second.resumedBytes, 8192);
    assert.equal(second.completed.length, 8);
    assert.ok(!starts.includes(0), `completed chunk 0 was fetched again: ${starts}`);
    assert.ok(!starts.includes(4096), `completed chunk 1 was fetched again: ${starts}`);
    assert.deepEqual([...starts].sort((a, b) => a - b), [8192, 12288, 16384, 20480, 24576, 28672]);
    assert.deepEqual(readFileSync(c.destination), payload);
  } finally {
    await close(server);
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('checksum mismatch keeps the part and a retry resets instead of reusing corrupt chunks', async () => {
  const c = makeCase('integrity');
  const payload = makePayload(16 * 1024);
  const etag = '"integrity-fixture-v1"';
  let starts = [];
  let rounds = 0;
  const server = createServer((request, response) => {
    const range = parseRange(request.headers.range);
    if (!range) return response.writeHead(200, { 'Content-Length': payload.length, ETag: etag }).end(payload);
    if (!(range.start === 0 && range.end === 0)) starts.push(range.start);
    else rounds += 1;
    const data = payload.subarray(range.start, range.end + 1);
    response.writeHead(206, {
      'Content-Range': `bytes ${range.start}-${range.end}/${payload.length}`,
      'Content-Length': data.length, ETag: etag,
    });
    response.end(data);
  });
  const origin = await listen(server);
  try {
    const base = {
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 2, chunkBytes: 4096, maxRetries: 0, retryBaseMs: 10,
    };
    const wrong = await runJob({ ...base, sha256: sha256(Buffer.from('not the payload')) });
    assert.equal(wrong.status, 'failed');
    assert.equal(wrong.errorCode, 'integrity_mismatch');
    assert.equal(wrong.actualSha256, sha256(payload));
    assert.notEqual(wrong.actualSha256, wrong.expectedSha256);
    assert.equal(existsSync(c.destination), false);
    assert.equal(statSync(pathsForJob(c.stateDir, c.destination).partPath).size, payload.length);
    assert.equal(wrong.chunksDone, 4);
    starts = [];
    const fixed = await runJob({ ...base, sha256: sha256(payload) });
    assert.equal(fixed.status, 'completed', fixed.error);
    assert.equal(fixed.actualSha256, sha256(payload));
    assert.equal(fixed.resumedBytes, 0);
    assert.deepEqual([...starts].sort((a, b) => a - b), [0, 4096, 8192, 12288]);
    assert.equal(rounds, 2);
    assert.deepEqual(readFileSync(c.destination), payload);
  } finally {
    await close(server);
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('origin without Range support falls back to one full GET and reports non-resumable', async () => {
  const c = makeCase('single');
  const payload = makePayload(40 * 1024);
  let fullGets = 0;
  let rangeRequests = 0;
  const server = createServer((request, response) => {
    if (request.headers.range) rangeRequests += 1;
    else fullGets += 1;
    response.writeHead(200, { 'Content-Type': 'application/octet-stream', 'Content-Length': payload.length });
    response.end(payload);
  });
  const origin = await listen(server);
  try {
    const final = await runJob({
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 4, chunkBytes: 4096, maxRetries: 1, retryBaseMs: 10, sha256: sha256(payload),
    });
    assert.equal(final.status, 'completed', final.error);
    assert.equal(final.mode, 'single');
    assert.equal(final.rangesSupported, false);
    assert.equal(final.resumable, false);
    assert.equal(final.effectiveWorkers, 0);
    assert.equal(final.totalBytes, payload.length);
    assert.equal(final.completedBytes, payload.length);
    assert.equal(final.actualSha256, sha256(payload));
    assert.ok(rangeRequests >= 1);
    assert.equal(fullGets, 1);
    assert.deepEqual(readFileSync(c.destination), payload);
  } finally {
    await close(server);
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('existing destination is never replaced without overwrite; overwrite promotes only after verification', async () => {
  const c = makeCase('overwrite');
  const oldBytes = Buffer.from('keep this existing file');
  const payload = makePayload(12 * 1024);
  const etag = '"overwrite-fixture-v1"';
  const server = createServer((request, response) => {
    const range = parseRange(request.headers.range);
    if (!range) return response.writeHead(200, { ETag: etag, 'Content-Length': payload.length }).end(payload);
    const data = payload.subarray(range.start, range.end + 1);
    response.writeHead(206, {
      'Content-Range': `bytes ${range.start}-${range.end}/${payload.length}`,
      'Content-Length': data.length, ETag: etag,
    });
    response.end(data);
  });
  const origin = await listen(server);
  try {
    mkdirSync(join(c.base, 'out'), { recursive: true });
    writeFileSync(c.destination, oldBytes);
    const base = {
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 2, chunkBytes: 4096, maxRetries: 0, retryBaseMs: 10, sha256: sha256(payload),
    };
    await assert.rejects(() => runJob(base), (error) => error.code === 'destination_exists');
    assert.deepEqual(readFileSync(c.destination), oldBytes);
    const replaced = await runJob({ ...base, overwrite: true });
    assert.equal(replaced.status, 'completed', replaced.error);
    assert.deepEqual(readFileSync(c.destination), payload);
    assert.equal(readdirSync(join(c.base, 'out')).some((name) => name.includes('dsh-backup')), false);
  } finally {
    await close(server);
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('ranged download publishes in-flight bytes, live speed, retry wait, and settles telemetry', async () => {
  const c = makeCase('live-progress');
  const payload = makePayload(32 * 1024);
  const etag = '"live-progress-fixture-v1"';
  let chunkOneAttempts = 0;
  const server = createServer((request, response) => {
    const range = parseRange(request.headers.range);
    if (!range || range.end === 0) {
      const bytes = range ? payload.subarray(0, 1) : payload;
      const headers = { 'Content-Length': bytes.length, ETag: etag };
      if (range) headers['Content-Range'] = `bytes 0-0/${payload.length}`;
      response.writeHead(range ? 206 : 200, headers).end(bytes);
      return;
    }
    const data = payload.subarray(range.start, range.end + 1);
    response.writeHead(206, {
      'Content-Range': `bytes ${range.start}-${range.end}/${payload.length}`,
      'Content-Length': data.length, ETag: etag,
    });
    if (range.start === 0) {
      // Keep this block in flight long enough to observe a real partial write.
      setTimeout(() => {
        if (response.destroyed) return;
        response.write(data.subarray(0, 8192));
        setTimeout(() => {
          if (!response.destroyed) response.end(data.subarray(8192));
        }, 900);
      }, 350);
      return;
    }
    chunkOneAttempts += 1;
    if (chunkOneAttempts === 1) {
      // A truncated body is retryable. Its discarded bytes must disappear from
      // the progress total while the worker waits for the next attempt.
      response.write(data.subarray(0, 4096));
      setTimeout(() => response.destroy(), 40);
      return;
    }
    response.end(data);
  });
  const origin = await listen(server);
  const paths = pathsForJob(c.stateDir, c.destination);
  try {
    const running = runJob({
      url: `${origin}/file.bin`, destination: c.destination, stateDir: c.stateDir,
      workers: 1, chunkBytes: 16 * 1024, maxRetries: 1, retryBaseMs: 700, sha256: sha256(payload),
    }).then((result) => ({ result }), (error) => ({ error }));
    let inFlight = null;
    let retrying = null;
    const deadline = Date.now() + 8_000;
    while (Date.now() < deadline && (!inFlight || !retrying)) {
      if (existsSync(paths.statePath)) {
        let snapshot;
        try { snapshot = JSON.parse(readFileSync(paths.statePath, 'utf8')); } catch { /* atomic rename */ }
        if (snapshot?.status === 'downloading') {
          if (snapshot.receivedBytes > snapshot.completedBytes && snapshot.receivedBytes < snapshot.totalBytes) inFlight = snapshot;
          if (snapshot.retryCount >= 1 && /interrupted; retrying/.test(snapshot.message)) retrying = snapshot;
        }
      }
      await sleep(15);
    }
    const outcome = await running;
    assert.equal(outcome.error, undefined);
    const final = outcome.result;
    assert.equal(final.status, 'completed', final.error);
    assert.ok(inFlight, 'no state exposed between the first byte and the end of the chunk');
    assert.equal(inFlight.totalBytes, payload.length);
    assert.equal(inFlight.completedBytes, 0);
    assert.equal(inFlight.activeChunks, 1);
    assert.equal(inFlight.receivedBytes, 8192);
    assert.ok(inFlight.speedBytesPerSecond > 0, `expected live speed, got ${inFlight.speedBytesPerSecond}`);
    assert.ok(Number.isFinite(inFlight.etaSeconds) && inFlight.etaSeconds > 0);
    assert.ok(Date.parse(inFlight.lastProgressAt) <= Date.parse(inFlight.updatedAt));
    assert.ok(retrying, 'no persisted retry countdown was observed');
    assert.equal(retrying.retryCount, 1);
    assert.equal(retrying.receivedBytes, retrying.completedBytes, 'discarded attempt bytes leaked into progress');
    assert.equal(retrying.activeChunks, 0);
    assert.equal(chunkOneAttempts, 2);
    assert.equal(final.receivedBytes, payload.length);
    assert.equal(final.activeChunks, 0);
    assert.equal(final.speedBytesPerSecond, 0);
    assert.equal(final.etaSeconds, null);
    assert.equal(final.retryCount, 1);
    assert.ok(final.bytesThisRun >= payload.length);
    assert.ok(final.averageBytesPerSecond > 0);
    assert.deepEqual(readFileSync(c.destination), payload);
  } finally {
    await close(server);
    rmSync(c.base, { recursive: true, force: true });
  }
});
