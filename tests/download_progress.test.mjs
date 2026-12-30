import assert from 'node:assert/strict';
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';

import {
  DOWNLOAD_PROGRESS_ROUTE,
  readDownloadProgress,
} from '../download_host.mjs';

const ROOT = join(process.cwd(), '.download-progress-test-data');

test.before(() => mkdirSync(ROOT, { recursive: true }));
test.after(() => rmSync(ROOT, { recursive: true, force: true }));

function makeCase(name) {
  const base = join(ROOT, `${name}-${Date.now()}-${Math.random().toString(16).slice(2)}`);
  const stateDir = join(base, 'state');
  mkdirSync(stateDir, { recursive: true });
  return { base, stateDir, config: { workspaceDir: base, downloadStateDir: stateDir } };
}

function writeJob(stateDir, jobId, state) {
  const dir = join(stateDir, 'jobs', jobId);
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, 'state.json'), JSON.stringify(state), 'utf8');
}

test('progress endpoint constant stays namespaced and authenticated in the host plugin', () => {
  assert.equal(DOWNLOAD_PROGRESS_ROUTE, '/api/dsh-rerank-resume/download-progress');
});

test('browser progress projection exposes live telemetry but not local paths, URLs, headers, or credentials', () => {
  const c = makeCase('live');
  const now = new Date().toISOString();
  const jobId = 'a'.repeat(32);
  writeJob(c.stateDir, jobId, {
    jobId,
    status: 'downloading',
    pid: process.pid,
    destination: join(c.base, 'private', 'model.safetensors'),
    url: 'https://example.invalid/file.bin?token=private-sentinel-token',
    headers: { Authorization: 'private-sentinel-header' },
    totalBytes: 4096,
    completedBytes: 512,
    receivedBytes: 1024,
    activeChunks: 2,
    workers: 4,
    effectiveWorkers: 4,
    speedBytesPerSecond: 2048,
    etaSeconds: 1,
    retryCount: 1,
    lastProgressAt: now,
    updatedAt: now,
  });
  try {
    const payload = readDownloadProgress(c.config);
    assert.equal(payload.ok, true);
    assert.equal(payload.activeCount, 1);
    assert.equal(payload.jobs.length, 1);
    const job = payload.jobs[0];
    assert.equal(job.name, 'model.safetensors');
    assert.equal(job.running, true);
    assert.equal(job.percent, 25);
    assert.equal(job.receivedBytes, 1024);
    assert.equal(job.activeChunks, 2);
    assert.equal(job.speedBytesPerSecond, 2048);
    assert.equal(job.retryCount, 1);
    assert.equal(Object.hasOwn(job, 'destination'), false);
    assert.equal(Object.hasOwn(job, 'url'), false);
    assert.equal(Object.hasOwn(job, 'headers'), false);
    assert.equal(Object.hasOwn(job, 'stateDir'), false);
    const serialized = JSON.stringify(payload);
    assert.equal(serialized.includes('private-sentinel-token'), false);
    assert.equal(serialized.includes('private-sentinel-header'), false);
    assert.equal(serialized.includes(c.base), false);
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('finished outcome lingers for the dock but stale terminal jobs are omitted', () => {
  const c = makeCase('terminal');
  try {
    writeFileSync(join(c.base, 'finished.bin'), Buffer.alloc(2048));
    writeJob(c.stateDir, 'b'.repeat(32), {
      jobId: 'b'.repeat(32), status: 'completed', destination: join(c.base, 'finished.bin'),
      totalBytes: 2048, completedBytes: 2048, completedAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    });
    let payload = readDownloadProgress(c.config);
    assert.equal(payload.activeCount, 0);
    assert.equal(payload.jobs.length, 1);
    assert.equal(payload.jobs[0].name, 'finished.bin');
    assert.equal(payload.jobs[0].percent, 100);

    const stale = new Date(Date.now() - 60_000).toISOString();
    writeJob(c.stateDir, 'c'.repeat(32), {
      jobId: 'c'.repeat(32), status: 'failed', destination: join(c.base, 'old.bin'),
      totalBytes: 2048, completedBytes: 100, failedAt: stale, updatedAt: stale,
    });
    payload = readDownloadProgress(c.config);
    assert.equal(payload.jobs.length, 1);
    assert.equal(payload.jobs[0].status, 'completed');
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('verifying, stalled and retrying projections never pass stale percentages or transfer estimates as live', () => {
  const c = makeCase('telemetry-state');
  const now = Date.now();
  try {
    writeJob(c.stateDir, 'd'.repeat(32), {
      jobId: 'd'.repeat(32), status: 'verifying', pid: process.pid,
      destination: join(c.base, 'verifying.bin'), totalBytes: 2048, receivedBytes: 2048,
      speedBytesPerSecond: 4096, etaSeconds: 8, updatedAt: new Date(now).toISOString(),
    });
    writeJob(c.stateDir, 'e'.repeat(32), {
      jobId: 'e'.repeat(32), status: 'downloading', pid: process.pid,
      destination: join(c.base, 'stalled.bin'), totalBytes: 4096, receivedBytes: 1024,
      speedBytesPerSecond: 2048, etaSeconds: 5,
      lastProgressAt: new Date(now - 10_000).toISOString(), updatedAt: new Date(now).toISOString(),
    });
    writeJob(c.stateDir, 'f'.repeat(32), {
      jobId: 'f'.repeat(32), status: 'downloading', pid: process.pid,
      destination: join(c.base, 'retrying.bin'), totalBytes: 4096, receivedBytes: 2048,
      speedBytesPerSecond: 1024, etaSeconds: 6, message: 'connection interrupted; retrying in 1s',
      lastProgressAt: new Date(now).toISOString(), updatedAt: new Date(now).toISOString(),
    });

    const jobs = new Map(readDownloadProgress(c.config).jobs.map((job) => [job.name, job]));
    assert.equal(jobs.get('verifying.bin').percent, null);
    assert.equal(jobs.get('verifying.bin').speedBytesPerSecond, 0);
    assert.equal(jobs.get('verifying.bin').etaSeconds, null);
    assert.equal(jobs.get('stalled.bin').stalled, true);
    assert.equal(jobs.get('stalled.bin').speedBytesPerSecond, 0);
    assert.equal(jobs.get('stalled.bin').etaSeconds, null);
    assert.equal(jobs.get('retrying.bin').stalled, false);
    assert.equal(jobs.get('retrying.bin').speedBytesPerSecond, 0);
    assert.equal(jobs.get('retrying.bin').etaSeconds, null);
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});

test('a completed record whose destination vanished is projected as a failure', () => {
  const c = makeCase('missing-destination');
  try {
    writeJob(c.stateDir, '9'.repeat(32), {
      jobId: '9'.repeat(32), status: 'completed', destination: join(c.base, 'gone.bin'),
      totalBytes: 2048, completedBytes: 2048, completedAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    });
    const job = readDownloadProgress(c.config).jobs[0];
    assert.equal(job.status, 'failed');
    assert.equal(job.errorCode, 'destination_missing');
    assert.equal(job.percent, null);
  } finally {
    rmSync(c.base, { recursive: true, force: true });
  }
});
