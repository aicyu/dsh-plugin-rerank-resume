import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { createServer } from 'node:http';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  buildAcceleratorSettings,
  createDownloadTool,
  DOWNLOAD_POLICY,
  executeDownload,
  renderDownloadResult,
} from '../download_host.mjs';
import { pathsForJob } from '../download_worker.mjs';

const ROOT = fileURLToPath(new URL('..', import.meta.url));
const TEST_ROOT = join(ROOT, '.download-host-test-data');
const signal = new AbortController().signal;

async function removeFixture(path) {
  // A completed worker can keep its working directory briefly while exiting.
  // Windows can transiently reject deleting that directory with EPERM/EBUSY.
  for (let attempt = 0; ; attempt += 1) {
    try {
      rmSync(path, { recursive: true, force: true });
      return;
    } catch (error) {
      const transient = ['EPERM', 'EBUSY', 'ENOTEMPTY'].includes(error.code);
      if (!transient || attempt >= 119) throw error;
      await new Promise((resolvePromise) => setTimeout(resolvePromise, 50));
    }
  }
}

test.before(() => mkdirSync(TEST_ROOT, { recursive: true }));
test.after(async () => removeFixture(TEST_ROOT));

function makeCase(name) {
  const base = join(TEST_ROOT, `${name}-${Date.now()}-${Math.random().toString(16).slice(2)}`);
  return {
    base,
    stateDir: join(base, 'state'),
    destination: join(base, 'out', 'download.bin'),
    config(extra = {}) {
      return {
        workspaceDir: base,
        downloadStateDir: this.stateDir,
        downloadWorkers: 3,
        downloadChunkBytes: 16_384,
        downloadMaxRetries: 0,
        downloadRetryBaseMs: 5,
        ...extra,
      };
    },
  };
}

async function listen(server) {
  await new Promise((resolvePromise) => server.listen(0, '127.0.0.1', resolvePromise));
  return `http://127.0.0.1:${server.address().port}`;
}

async function close(server) {
  server.closeAllConnections?.();
  await new Promise((resolvePromise) => server.close(resolvePromise));
}

function makePayload(length) {
  const payload = Buffer.alloc(length);
  for (let index = 0; index < length; index += 1) payload[index] = (index * 53 + 7) % 251;
  return payload;
}

function sha256(payload) {
  return createHash('sha256').update(payload).digest('hex');
}

test('settings, schema and input validation stay separate from the legacy reranker settings', async () => {
  const c = makeCase('validation');
  try {
    const settings = buildAcceleratorSettings(c.config({
      workers: 12, chunkBytes: 999_999, retryBaseMs: 1,
      stateDir: 'legacy-must-be-ignored',
    }));
    assert.equal(settings.stateDir, c.stateDir);
    assert.equal(settings.workers, 3);
    assert.equal(settings.chunkBytes, 16_384);
    assert.equal(settings.maxRetries, 0);
    assert.equal(settings.retryBaseMs, 5);
    const tool = createDownloadTool(() => c.config());
    assert.equal(tool.name, 'download_accelerated');
    assert.deepEqual(tool.parameters.properties.action.enum, ['start', 'status', 'cancel', 'list']);
    assert.deepEqual(tool.parameters.required, ['action']);
    assert.equal(tool.parameters.additionalProperties, false);
    assert.equal(tool.parameters.properties.headers.additionalProperties.type, 'string');
    assert.equal(tool.timeoutMs, 180_000);
    assert.equal(tool.isConcurrencySafe({ action: 'status' }), true);
    assert.equal(tool.isConcurrencySafe({ action: 'cancel' }), false);
    assert.match(DOWNLOAD_POLICY, /download_accelerated/);

    const invalidUrl = await executeDownload({ action: 'start', url: 'ftp://invalid/file' }, { signal }, c.config());
    assert.equal(invalidUrl.ok, false);
    const badSha = await executeDownload({
      action: 'start', url: 'https://example.invalid/file', destination: c.destination, sha256: 'abc',
    }, { signal }, c.config());
    assert.equal(badSha.errorCode, 'invalid_sha256');
    const badHeaders = await executeDownload({
      action: 'start', url: 'https://example.invalid/file', destination: c.destination, headers: { 'X-Test': 5 },
    }, { signal }, c.config());
    assert.equal(badHeaders.errorCode, 'invalid_headers');
    mkdirSync(c.destination, { recursive: true });
    const directory = await executeDownload({
      action: 'start', url: 'https://example.invalid/file', destination: c.destination,
    }, { signal }, c.config());
    assert.equal(directory.ok, false);
    assert.match(directory.message, /目录/);
    assert.equal((await executeDownload({ action: 'status' }, { signal }, c.config())).ok, false);
    assert.equal((await executeDownload({ action: 'list' }, { signal }, c.config())).count, 0);
    assert.match(renderDownloadResult(invalidUrl), /请求未执行/);
    assert.match(renderDownloadResult({ action: 'list', count: 0, jobs: [] }), /暂无下载作业/);
  } finally {
    await removeFixture(c.base);
  }
});

test('tool starts a detached worker, waits for a fresh result after failure, persists no header secret, and lists jobs', async () => {
  const c = makeCase('background');
  const payload = makePayload(64 * 1024);
  const etag = '"host-fixture-v1"';
  let fail = true;
  let chunkRequests = 0;
  let sawHeader = false;
  const server = createServer((request, response) => {
    if (request.headers['x-dsh-test'] === 'private-sentinel-value') sawHeader = true;
    if (fail) {
      response.writeHead(503, { 'Content-Length': 0 }).end();
      return;
    }
    const match = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range || '');
    if (!match) {
      response.writeHead(200, { ETag: etag, 'Content-Length': payload.length }).end(payload);
      return;
    }
    const start = Number(match[1]);
    const end = Math.min(payload.length - 1, Number(match[2]));
    if (!(start === 0 && end === 0)) chunkRequests += 1;
    const data = payload.subarray(start, end + 1);
    response.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${payload.length}`,
      'Content-Length': data.length,
      ETag: etag,
    });
    response.end(data);
  });
  const origin = await listen(server);
  const exec = { signal };
  try {
    const tool = createDownloadTool(() => c.config());
    const args = {
      action: 'start',
      url: `${origin}/artifact.bin?sig=opaque`,
      destination: c.destination,
      workers: 3,
      chunk_bytes: 16_384,
      max_retries: 0,
      sha256: sha256(payload),
      headers: { 'X-DSH-Test': 'private-sentinel-value' },
      wait_seconds: 20,
    };
    const failed = await tool.execute(args, exec);
    assert.equal(failed.ok, true, failed.message);
    assert.equal(failed.action, 'start');
    assert.equal(failed.status, 'failed');
    assert.equal(failed.errorCode, 'http_503');
    assert.match(failed.jobId, /^[a-f0-9]{32}$/);
    assert.equal(existsSync(c.destination), false);
    assert.equal(sawHeader, true);

    fail = false;
    const completed = await tool.execute(args, exec);
    assert.equal(completed.ok, true, completed.message);
    assert.equal(completed.status, 'completed', completed.error);
    assert.equal(completed.error, null);
    assert.equal(completed.percent, 100);
    assert.equal(completed.originalStatus, 'completed');
    assert.equal(completed.mode, 'ranged');
    assert.equal(completed.actualSha256, sha256(payload));
    assert.equal(completed.url, `${origin}/artifact.bin?sig=%5Bredacted%5D`);
    assert.equal(JSON.stringify(completed).includes('sig=opaque'), false);
    assert.deepEqual(readFileSync(c.destination), payload);
    assert.ok(chunkRequests >= 1);
    assert.equal(sawHeader, true);

    const jobDir = join(c.stateDir, 'jobs', completed.jobId);
    const stateText = readFileSync(join(jobDir, 'state.json'), 'utf8');
    assert.equal(stateText.includes('private-sentinel-value'), false);
    assert.equal(stateText.includes('x-dsh-test'), false);
    assert.equal(existsSync(pathsForJob(c.stateDir, c.destination).lockPath), false);
    assert.equal(existsSync(pathsForJob(c.stateDir, c.destination).partPath), false);

    const beforeRepeat = chunkRequests;
    const repeated = await tool.execute(args, exec);
    assert.equal(repeated.already_completed, true);
    assert.equal(repeated.status, 'completed');
    assert.equal(chunkRequests, beforeRepeat);

    const byId = await tool.execute({ action: 'status', job_id: completed.jobId }, exec);
    assert.equal(byId.ok, true);
    assert.equal(byId.status, 'completed');
    assert.equal(byId.running, false);
    const byDestination = await executeDownload({ action: 'status', destination: c.destination }, exec, c.config());
    assert.equal(byDestination.jobId, completed.jobId);
    const listed = await tool.execute({ action: 'list', limit: 5 }, exec);
    assert.equal(listed.count, 1);
    assert.equal(listed.jobs[0].jobId, completed.jobId);
    const rendered = tool.output.render(args, completed)[0].text;
    assert.match(rendered, /已完成/);
    assert.match(rendered, /HTTP Range 并发/);
    assert.match(rendered, /作业 ID/);
    assert.match(tool.output.render(args, listed)[0].text, /最近作业（1 个）/);
  } finally {
    await close(server);
    await removeFixture(c.base);
  }
});

test('cancel stops between chunks, reports cancelled, and a repeated start resumes completed bytes', async () => {
  const c = makeCase('cancel');
  const payload = makePayload(256 * 1024);
  const etag = '"cancel-fixture-v1"';
  let delayMs = 220;
  let pauseChunks = true;
  const server = createServer((request, response) => {
    const match = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range || '');
    if (!match) {
      response.writeHead(200, { ETag: etag, 'Content-Length': payload.length }).end(payload);
      return;
    }
    const start = Number(match[1]);
    const end = Math.min(payload.length - 1, Number(match[2]));
    const data = payload.subarray(start, end + 1);
    const finish = () => {
      if (response.destroyed) return;
      response.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${payload.length}`,
        'Content-Length': data.length,
        ETag: etag,
      });
      response.end(data);
    };
    if (pauseChunks && !(start === 0 && end === 0)) setTimeout(finish, delayMs);
    else finish();
  });
  const origin = await listen(server);
  const exec = { signal };
  try {
    const tool = createDownloadTool(() => c.config());
    const args = {
      action: 'start', url: `${origin}/slow.bin?sig=cancel-secret`, destination: c.destination,
      workers: 1, chunk_bytes: 16_384, max_retries: 0, sha256: sha256(payload), wait_seconds: 0,
    };
    const started = await tool.execute(args, exec);
    assert.equal(started.accepted, true, started.message);
    assert.equal(started.url, `${origin}/slow.bin?sig=%5Bredacted%5D`);
    assert.equal(JSON.stringify(started).includes('cancel-secret'), false);
    let progress = null;
    for (let attempt = 0; attempt < 100; attempt += 1) {
      await new Promise((resolvePromise) => setTimeout(resolvePromise, 25));
      const current = await tool.execute({ action: 'status', job_id: started.jobId }, exec);
      if (current.ok && current.chunksDone >= 1 && current.status !== 'completed') {
        progress = current;
        break;
      }
      if (current.status === 'completed' || current.status === 'failed') break;
    }
    assert.ok(progress, 'worker did not reach a running progress checkpoint');
    assert.equal(progress.running, true);
    assert.ok(progress.completedBytes >= 16_384);
    const cancelled = await tool.execute({ action: 'cancel', job_id: started.jobId, wait_seconds: 15 }, exec);
    assert.equal(cancelled.ok, true, cancelled.message);
    assert.equal(cancelled.cancel_requested, true);
    assert.equal(cancelled.status, 'cancelled', cancelled.message);
    assert.equal(cancelled.running, false);
    assert.equal(existsSync(c.destination), false);
    assert.ok(cancelled.completedBytes > 0);
    assert.match(tool.output.render({ action: 'cancel' }, cancelled)[0].text, /已取消/);

    pauseChunks = false;
    const final = await tool.execute({ ...args, wait_seconds: 20 }, exec);
    assert.equal(final.status, 'completed', final.error);
    assert.equal(final.resumedBytes, cancelled.completedBytes);
    assert.equal(final.actualSha256, sha256(payload));
    assert.deepEqual(readFileSync(c.destination), payload);
  } finally {
    await close(server);
    await removeFixture(c.base);
  }
});

test('overwrite is refused before spawning unless explicitly requested', async () => {
  const c = makeCase('existing');
  try {
    mkdirSync(join(c.base, 'out'), { recursive: true });
    writeFileSync(c.destination, 'old immutable bytes');
    const tool = createDownloadTool(() => c.config());
    const result = await tool.execute({
      action: 'start', url: 'https://example.invalid/file', destination: c.destination,
    }, { signal });
    assert.equal(result.ok, false);
    assert.equal(result.errorCode, 'destination_exists');
    assert.equal(readFileSync(c.destination, 'utf8'), 'old immutable bytes');
  } finally {
    await removeFixture(c.base);
  }
});
