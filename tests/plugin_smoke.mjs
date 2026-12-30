import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  apply,
  buildSettings,
  formatBytes,
  inspectStatus,
  renderResult,
} from '../index.js';

const ROOT = dirname(dirname(fileURLToPath(import.meta.url)));
const TEST_ROOT = join(ROOT, '.node-test-data');

test.before(() => {
  mkdirSync(TEST_ROOT, { recursive: true });
});

test.after(() => {
  rmSync(TEST_ROOT, { recursive: true, force: true });
});

function makeCase(name) {
  const base = join(TEST_ROOT, `${name}-${Date.now()}-${Math.random().toString(16).slice(2)}`);
  const repo = join(base, 'repo');
  const stateDir = join(base, 'state');
  mkdirSync(join(repo, 'blobs'), { recursive: true });
  mkdirSync(join(repo, 'snapshots', 'snap'), { recursive: true });
  mkdirSync(stateDir, { recursive: true });
  return { base, repo, stateDir, snapshot: join(repo, 'snapshots', 'snap', 'model.safetensors') };
}

function makeContext() {
  const tools = new Map();
  const prompts = new Map();
  const routes = [];
  const webServer = {
    register(route) {
      routes.push(route);
      return () => {};
    },
  };
  const ctx = {
      effect(factory) {
        const dispose = factory();
        assert.equal(typeof dispose, 'function');
        dispose();
        return dispose;
      },
      tools: {
        register(definition) {
          tools.set(definition.name, definition);
          return () => {};
        },
      },
      systemPrompt: {
        section(section) {
          prompts.set(section.name, section);
          return () => {};
        },
      },
      // Match the real Cordis surface: the root context throws when an
      // uninjected service is read; only `ctx.inject` exposes `webServer`.
      inject(names, callback) {
        assert.deepEqual(names, ['webServer']);
        callback({ effect: ctx.effect, webServer });
      },
  };
  Object.defineProperty(ctx, 'webServer', {
    get() { throw new Error('cannot get property "webServer" without inject'); },
  });
  return {
    tools,
    prompts,
    routes,
    ctx,
  };
}

test('real cache status is complete before a fresh checksum pass', () => {
  const c = makeCase('real');
  try {
    const settings = buildSettings({ stateDir: c.stateDir });
    const status = inspectStatus(settings);
    assert.equal(status.phase, 'complete');
    assert.equal(status.running, false);
    assert.equal(status.blob.size, 1112206140);
    assert.equal(status.snapshot.size, 1112206140);
    assert.equal(status.verified, null);
    assert.match(renderResult(status), /重排模型续传 · 已完成/);
    assert.match(renderResult(status), /action="verify"/);
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('status distinguishes resumable, ready-to-verify, and complete fixtures', () => {
  const c = makeCase('phases');
  try {
    const payload = Buffer.alloc(4096, 0x5a);
    const expectedSha256 = createHash('sha256').update(payload).digest('hex');
    const settings = buildSettings({
      repoDir: c.repo,
      stateDir: c.stateDir,
      expectedSize: payload.length,
      expectedSha256,
      chunkBytes: 1024,
      workers: 2,
    });
    writeFileSync(settings.incompletePath, payload.subarray(0, 1500));
    let status = inspectStatus(settings);
    assert.equal(status.phase, 'resumable');
    assert.equal(status.progress.percent, 36.6);
    assert.match(status.guidance, /action="start"/);

    writeFileSync(settings.incompletePath, payload);
    status = inspectStatus(settings);
    assert.equal(status.phase, 'ready_to_verify');
    assert.equal(status.progress.percent, 100);

    writeFileSync(settings.blobPath, payload);
    writeFileSync(c.snapshot, payload);
    status = inspectStatus(settings);
    assert.equal(status.phase, 'complete');
    assert.equal(status.verified, null);
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('registered rerank_resume verifies a fixture and start is a no-op when complete', async () => {
  const c = makeCase('tool');
  try {
    const payload = Buffer.alloc(8192);
    for (let i = 0; i < payload.length; i += 1) payload[i] = (i * 19 + 3) % 256;
    const expectedSha256 = createHash('sha256').update(payload).digest('hex');
    const settings = buildSettings({
      repoDir: c.repo,
      stateDir: c.stateDir,
      expectedSize: payload.length,
      expectedSha256,
      chunkBytes: 2048,
      workers: 2,
    });
    writeFileSync(settings.blobPath, payload);
    writeFileSync(c.snapshot, payload);

    const mock = makeContext();
    apply(mock.ctx, {
      repoDir: c.repo,
      stateDir: c.stateDir,
      expectedSize: payload.length,
      expectedSha256,
      chunkBytes: 2048,
      workers: 2,
    });
    assert.deepEqual([...mock.tools.keys()].sort(), ['download_accelerated', 'rerank_resume']);
    assert.ok(mock.prompts.has('tool:download_accelerated'));
    assert.equal(mock.routes.length, 1);
    assert.equal(mock.routes[0].path, '/api/dsh-rerank-resume/download-progress');
    assert.equal(mock.routes[0].auth, 'required');
    assert.equal(typeof mock.routes[0].handler, 'function');
    const headers = {};
    let body;
    let status;
    mock.routes[0].handler({ method: 'GET' }, {
      writeHead(code, value) { status = code; Object.assign(headers, value); },
      end(value) { body = value; },
    });
    assert.equal(status, 200);
    assert.equal(JSON.parse(body).ok, true);
    assert.match(headers['Content-Type'], /application\/json/);
    assert.equal(headers['Cache-Control'], 'no-store');
    let rejectedStatus;
    mock.routes[0].handler({ method: 'POST' }, {
      writeHead(code) { rejectedStatus = code; },
      end(value) { body = value; },
    });
    assert.equal(rejectedStatus, 405);
    assert.equal(JSON.parse(body).ok, false);
    const registered = mock.tools.get('rerank_resume');
    assert.equal(registered.parameters.properties.action.enum.join(','), 'status,start,verify');
    const signal = new AbortController().signal;

    const verified = await registered.execute({ action: 'verify' }, { signal });
    assert.equal(verified.ok, true);
    assert.equal(verified.verification.status, 'matched');
    assert.equal(verified.verification.sha256, expectedSha256);
    assert.equal(verified.verified, true);
    assert.equal(verified.verificationResult, 'matched');
    assert.match(registered.output.render({ action: 'verify' }, verified)[0].text, /SHA-256：已校验通过/);

    const again = await registered.execute({ action: 'status', wait_seconds: 0 }, { signal });
    assert.equal(again.phase, 'complete');
    assert.equal(again.verified, true);

    const started = await registered.execute({ action: 'start' }, { signal });
    assert.equal(started.action, 'start');
    assert.equal(started.phase, 'complete');
    assert.match(started.message, /未重复下载/);
    assert.equal(started.progress.percent, 100);
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('registered rerank_resume starts the background worker and resumes a partial fixture', async () => {
  const c = makeCase('start');
  const payload = Buffer.alloc(700_000);
  for (let i = 0; i < payload.length; i += 1) payload[i] = (i * 37 + 11) % 251;
  const expectedSha256 = createHash('sha256').update(payload).digest('hex');
  const seed = 100_000;
  const requests = [];
  const server = createServer((request, response) => {
    const match = /^bytes=(\d+)-(\d+)$/.exec(request.headers.range || '');
    if (request.url !== '/model.safetensors' || !match) {
      response.writeHead(400).end();
      return;
    }
    const start = Number(match[1]);
    const end = Number(match[2]);
    requests.push([start, end]);
    const data = payload.subarray(start, end + 1);
    response.writeHead(206, {
      'Content-Type': 'application/octet-stream',
      'Content-Range': `bytes ${start}-${end}/${payload.length}`,
      'Content-Length': data.length,
    });
    response.end(data);
  });
  await new Promise((resolvePromise) => server.listen(0, '127.0.0.1', resolvePromise));
  try {
    const { port } = server.address();
    const settings = buildSettings({
      repoDir: c.repo,
      stateDir: c.stateDir,
      expectedSize: payload.length,
      expectedSha256,
      chunkBytes: 131_072,
      workers: 2,
      maxRetries: 2,
      url: `http://127.0.0.1:${port}/model.safetensors`,
    });
    writeFileSync(settings.incompletePath, payload.subarray(0, seed));

    const mock = makeContext();
    apply(
      mock.ctx,
      {
        repoDir: c.repo,
        stateDir: c.stateDir,
        expectedSize: payload.length,
        expectedSha256,
        chunkBytes: 131_072,
        workers: 2,
        maxRetries: 2,
        url: `http://127.0.0.1:${port}/model.safetensors`,
      },
    );
    const registered = mock.tools.get('rerank_resume');
    const signal = new AbortController().signal;
    const result = await registered.execute(
      { action: 'start', wait_seconds: 20 },
      { signal },
    );
    assert.equal(result.action, 'start');
    assert.equal(result.phase, 'complete', result.message + (result.worker?.error || ''));
    assert.equal(result.running, false);
    assert.equal(result.verified, true);
    assert.equal(result.progress.percent, 100);
    assert.equal(result.blob.size, payload.length);
    assert.equal(result.snapshot.size, payload.length);
    assert.equal(settings.blobPath, result.blob.path);
    assert.ok(requests.length > 0);
    assert.ok(requests.every(([start]) => start >= seed));
    const finalBytes = (await import('node:fs')).readFileSync(settings.blobPath);
    assert.deepEqual(finalBytes, payload);
    assert.match(registered.output.render({ action: 'start' }, result)[0].text, /已完成/);
    if (result.worker?.pid) {
      for (let i = 0; i < 30; i += 1) {
        try {
          process.kill(result.worker.pid, 0);
        } catch {
          break;
        }
        await new Promise((resolvePromise) => setTimeout(resolvePromise, 100));
      }
    }
  } finally {
    server.closeAllConnections?.();
    await new Promise((resolvePromise) => server.close(resolvePromise));
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('byte formatting stays human-readable', () => {
  assert.equal(formatBytes(1112206140), '1.04 GiB');
  assert.equal(formatBytes(508499480), '484.9 MiB');
});
