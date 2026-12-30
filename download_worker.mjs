#!/usr/bin/env node
/**
 * Dependency-free HTTP(S) download worker used by the DSH download_accelerated
 * tool. It uses concurrent byte ranges when the origin supports them, keeps a
 * durable per-chunk checkpoint, and falls back to one ordinary GET otherwise.
 */
import { createHash } from 'node:crypto';
import {
  closeSync,
  copyFileSync,
  createReadStream,
  existsSync,
  ftruncateSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
  writeSync,
} from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import { homedir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const VERSION = 1;
const MiB = 1024 * 1024;
const DEFAULT_WORKERS = 8;
const MAX_WORKERS = 32;
const DEFAULT_CHUNK_BYTES = 4 * MiB;
const MIN_CHUNK_BYTES = 1024;
const MAX_CHUNK_BYTES = 64 * MiB;
const DEFAULT_MAX_RETRIES = 6;
const MAX_RETRIES = 20;
const MAX_REDIRECTS = 10;
const REQUEST_TIMEOUT_MS = 45_000;
// Persist an in-flight ranged download at most twice a second. The progress
// snapshot is also refreshed immediately when a chunk commits bytes.
const PROGRESS_FLUSH_MS = 500;
const ACTIVE_STATUSES = new Set(['starting', 'probing', 'downloading', 'verifying']);
const USER_AGENT = 'DSH-DownloadAccelerator/2.0 (+https://deepseek.com)';
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);
const RETRYABLE_STATUSES = new Set([408, 425, 429, 500, 502, 503, 504]);
const RESERVED_HEADERS = new Set([
  'host', 'connection', 'content-length', 'transfer-encoding', 'range', 'if-range',
  'accept-encoding',
]);

function integerInRange(value, fallback, min, max) {
  const number = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  return Number.isInteger(number) && number >= min && number <= max ? number : fallback;
}

export function buildDownloadSettings(config = {}) {
  const env = process.env;
  const dshHome = env.DSH_HOME || join(homedir(), '.dsh');
  const stateDir = resolve(String(
    config.stateDir || env.DOWNLOAD_ACCELERATOR_STATE_DIR || join(dshHome, 'download-accelerator'),
  ));
  const workers = integerInRange(config.workers, DEFAULT_WORKERS, 1, MAX_WORKERS);
  const chunkBytes = integerInRange(config.chunkBytes, DEFAULT_CHUNK_BYTES, MIN_CHUNK_BYTES, MAX_CHUNK_BYTES);
  const maxRetries = integerInRange(config.maxRetries, DEFAULT_MAX_RETRIES, 0, MAX_RETRIES);
  const retryBaseMs = integerInRange(config.retryBaseMs, 500, 0, 60_000);
  return { stateDir, workers, chunkBytes, maxRetries, retryBaseMs };
}

export function sanitizeUrl(input) {
  try {
    const url = new URL(String(input));
    url.username = '';
    url.password = '';
    url.hash = '';
    for (const [key] of [...url.searchParams]) {
      if (/(token|secret|password|passwd|auth|credential|signature|(^|[-_])sig($|[-_])|(^|[-_])key($|[-_])|expires)/i.test(key)) {
        url.searchParams.set(key, '[redacted]');
      }
    }
    return url.href;
  } catch {
    return '[invalid-url]';
  }
}

function destinationKey(destination) {
  const full = resolve(destination);
  return process.platform === 'win32' ? full.toLowerCase() : full;
}

export function jobIdFor(destination) {
  return createHash('sha256').update(`dsh-download-v1\0${destinationKey(destination)}`).digest('hex').slice(0, 32);
}

export function pathsForJob(stateDir, destination) {
  const jobId = jobIdFor(destination);
  const jobDir = join(resolve(stateDir), 'jobs', jobId);
  return {
    jobId,
    jobDir,
    statePath: join(jobDir, 'state.json'),
    partPath: join(jobDir, 'data.part'),
    lockPath: join(jobDir, 'worker.lock'),
    cancelPath: join(jobDir, 'cancel.flag'),
    logPath: join(jobDir, 'worker.log'),
  };
}

export function readJobState(stateDir, destination) {
  try {
    return JSON.parse(readFileSync(pathsForJob(stateDir, destination).statePath, 'utf8'));
  } catch {
    return null;
  }
}

export function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return Boolean(error && error.code === 'EPERM');
  }
}

function readJson(path) {
  try {
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch {
    return null;
  }
}

function writeJsonAtomic(path, value) {
  mkdirSync(dirname(path), { recursive: true });
  const temp = `${path}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
  writeFileSync(temp, `${JSON.stringify(value, null, 2)}\n`, { encoding: 'utf8', mode: 0o600 });
  try {
    renameSync(temp, path);
  } catch (error) {
    try {
      rmSync(path, { force: true });
      renameSync(temp, path);
    } catch {
      rmSync(temp, { force: true });
      throw error;
    }
  }
}

function appendLog(path, message) {
  try {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, `${new Date().toISOString()} ${message}\n`, { encoding: 'utf8', flag: 'a', mode: 0o600 });
  } catch {
    // Logging must never break a download.
  }
}

function statOrNull(path) {
  try {
    return statSync(path);
  } catch {
    return null;
  }
}

function headerValue(headers, name) {
  const value = headers[name];
  return Array.isArray(value) ? value[0] : value;
}

function normalizedHeaders(input) {
  const result = {};
  if (!input || typeof input !== 'object' || Array.isArray(input)) return result;
  for (const [name, value] of Object.entries(input)) {
    if (typeof value !== 'string') throw new FatalDownloadError(`Header ${name} must have a string value`, 'invalid_headers');
    if (RESERVED_HEADERS.has(name.toLowerCase())) continue;
    result[name.toLowerCase()] = value;
  }
  return result;
}

function contentEncodingIsIdentity(headers) {
  const encoding = headerValue(headers, 'content-encoding');
  return !encoding || /^\s*identity\s*$/i.test(encoding);
}

function parseContentRange(value) {
  const match = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i.exec(String(value || '').trim());
  if (!match) return null;
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = match[3] === '*' ? null : Number(match[3]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start) return null;
  if (total !== null && (!Number.isSafeInteger(total) || end >= total)) return null;
  return { start, end, total };
}

function parseNonNegativeInteger(value) {
  if (value === undefined || value === null || !/^\d+$/.test(String(value).trim())) return null;
  const number = Number(String(value).trim());
  return Number.isSafeInteger(number) ? number : null;
}

class DownloadError extends Error {
  constructor(message, code, retryable = true) {
    super(message);
    this.name = this.constructor.name;
    this.code = code;
    this.retryable = retryable;
  }
}

class FatalDownloadError extends DownloadError {
  constructor(message, code = 'download_failed') {
    super(message, code, false);
  }
}

class HttpStatusError extends DownloadError {
  constructor(status, retryAfterMs = null) {
    super(`HTTP request failed with status ${status}`, `http_${status}`, RETRYABLE_STATUSES.has(status));
    this.status = status;
    this.retryAfterMs = retryAfterMs;
  }
}

class CancelledDownload extends DownloadError {
  constructor() {
    super('Download cancelled by request', 'cancelled', false);
  }
}

class DestinationExistsError extends FatalDownloadError {
  constructor(destination) {
    super(`Destination already exists: ${destination}`, 'destination_exists');
  }
}

function retryAfterMilliseconds(headers) {
  const raw = headerValue(headers, 'retry-after');
  if (!raw) return null;
  const seconds = Number(raw);
  if (Number.isFinite(seconds) && seconds >= 0) return Math.min(seconds * 1000, 30_000);
  const date = Date.parse(raw);
  if (Number.isFinite(date)) return Math.min(Math.max(0, date - Date.now()), 30_000);
  return null;
}

function sleepAbort(ms, signal) {
  return new Promise((resolvePromise, reject) => {
    if (signal?.aborted) {
      reject(new CancelledDownload());
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolvePromise();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      reject(new CancelledDownload());
    }
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Retry an idempotent operation. Errors opt out with retryable=false; otherwise
 * transport errors, truncated bodies, and transient HTTP statuses are retried.
 */
async function withRetries(label, fn, options) {
  const { maxRetries, retryBaseMs, signal, log, onRetry } = options;
  let lastError;
  for (let attempt = 0; attempt <= maxRetries; attempt += 1) {
    if (signal?.aborted) throw new CancelledDownload();
    try {
      return await fn(attempt);
    } catch (error) {
      lastError = error;
      if (error instanceof CancelledDownload || signal?.aborted) {
        const cancelled = new CancelledDownload();
        cancelled.cause = error;
        throw cancelled;
      }
      if (error?.retryable === false || attempt >= maxRetries) {
        if (attempt > 0 && error instanceof Error) error.message += ` (after ${attempt + 1} attempts)`;
        throw error;
      }
      let wait = retryBaseMs * 2 ** Math.min(attempt, 5) * (0.8 + Math.random() * 0.4);
      wait = Math.min(wait, 10_000);
      if (Number.isFinite(error?.retryAfterMs)) wait = Math.min(Math.max(wait, error.retryAfterMs), 30_000);
      log(`${label} attempt ${attempt + 1} failed: ${error?.message || error}; retrying in ${Math.round(wait)}ms`);
      // An optional observer lets the job report that it is waiting to retry
      // instead of looking stalled in its last progress snapshot.
      if (typeof onRetry === 'function') {
        try { onRetry({ label, attempt, error, waitMs: wait }); } catch { /* progress must not break retries */ }
      }
      await sleepAbort(wait, signal);
    }
  }
  throw lastError;
}

function rawGet(url, headers, context) {
  return new Promise((resolvePromise, reject) => {
    const transport = url.protocol === 'https:' ? https : http;
    const agent = url.protocol === 'https:' ? context.httpsAgent : context.httpAgent;
    let request;
    try {
      request = transport.request(url, { method: 'GET', headers, agent, signal: context.signal }, (response) => {
        resolvePromise(response);
      });
    } catch (error) {
      reject(error);
      return;
    }
    request.setTimeout(REQUEST_TIMEOUT_MS, () => {
      const error = new Error('HTTP socket timed out');
      error.code = 'ETIMEDOUT';
      request.destroy(error);
    });
    request.on('error', reject);
    request.end();
  });
}

/**
 * GET with manual redirect handling, raw (never decompressed) bytes, and
 * sensitive-header stripping when a redirect changes origin.
 */
async function openResponse(initialUrl, baseHeaders, context) {
  let url = new URL(initialUrl);
  let headers = { ...baseHeaders };
  for (let redirect = 0; redirect <= MAX_REDIRECTS; redirect += 1) {
    if (!['http:', 'https:'].includes(url.protocol)) {
      throw new FatalDownloadError('Only http:// and https:// downloads are supported', 'unsupported_protocol');
    }
    let response;
    try {
      response = await rawGet(url, headers, context);
    } catch (error) {
      if (context.signal?.aborted) throw new CancelledDownload();
      throw error;
    }
    if (!REDIRECT_STATUSES.has(response.statusCode)) return response;
    const location = headerValue(response.headers, 'location');
    response.on('error', () => {});
    response.destroy();
    if (!location) throw new FatalDownloadError(`Redirect response ${response.statusCode} has no Location header`, 'bad_redirect');
    if (redirect === MAX_REDIRECTS) throw new FatalDownloadError(`Too many redirects (limit ${MAX_REDIRECTS})`, 'too_many_redirects');
    let next;
    try {
      next = new URL(location, url);
    } catch {
      throw new FatalDownloadError('Redirect response has an invalid Location header', 'bad_redirect');
    }
    if (!['http:', 'https:'].includes(next.protocol)) {
      throw new FatalDownloadError('Redirect targets an unsupported protocol', 'unsupported_protocol');
    }
    if (url.origin !== next.origin) {
      const nextHeaders = { ...headers };
      delete nextHeaders.authorization;
      delete nextHeaders.cookie;
      delete nextHeaders['proxy-authorization'];
      headers = nextHeaders;
    }
    url = next;
  }
  throw new FatalDownloadError('Redirect loop', 'too_many_redirects');
}

function strongEtag(etag) {
  return Boolean(etag && !/^\s*W\//i.test(etag));
}

function responseChanged(response, probe) {
  const etag = headerValue(response.headers, 'etag') || null;
  const lastModified = headerValue(response.headers, 'last-modified') || null;
  if (probe.etag && etag && probe.etag !== etag) return true;
  if (probe.lastModified && lastModified && probe.lastModified !== lastModified) return true;
  return false;
}

function requireIdentity(response) {
  if (!contentEncodingIsIdentity(response.headers)) {
    response.on('error', () => {});
    response.destroy();
    throw new FatalDownloadError(
      `Origin applied Content-Encoding ${headerValue(response.headers, 'content-encoding')} despite Accept-Encoding: identity`,
      'unsupported_content_encoding',
    );
  }
}

function requireStatus(response, expected) {
  if (response.statusCode === expected) return;
  const status = response.statusCode;
  const retryAfterMs = retryAfterMilliseconds(response.headers);
  response.on('error', () => {});
  response.destroy();
  throw new HttpStatusError(status, retryAfterMs);
}

function buildRequestHeaders(rawHeaders, rawUrl) {
  let url;
  try {
    url = new URL(rawUrl);
  } catch {
    throw new FatalDownloadError('url is not a valid URL', 'invalid_url');
  }
  if (!['http:', 'https:'].includes(url.protocol)) {
    throw new FatalDownloadError('Only http:// and https:// downloads are supported', 'unsupported_protocol');
  }
  const userHeaders = normalizedHeaders(rawHeaders);
  const headers = {
    ...userHeaders,
    'accept-encoding': 'identity',
    accept: userHeaders.accept || '*/*',
    'user-agent': userHeaders['user-agent'] || USER_AGENT,
  };
  if ((url.username || url.password) && !headers.authorization) {
    const username = decodeURIComponent(url.username);
    const password = decodeURIComponent(url.password);
    headers.authorization = `Basic ${Buffer.from(`${username}:${password}`).toString('base64')}`;
  }
  url.username = '';
  url.password = '';
  url.hash = '';
  return { requestUrl: url.href, headers };
}

async function probeSource(requestUrl, headers, context) {
  const response = await openResponse(requestUrl, { ...headers, range: 'bytes=0-0' }, context);
  try {
    requireIdentity(response);
    const status = response.statusCode;
    const etag = headerValue(response.headers, 'etag') || null;
    const lastModified = headerValue(response.headers, 'last-modified') || null;
    const common = { etag, lastModified, strongEtag: strongEtag(etag) };
    if (status === 206) {
      const range = parseContentRange(headerValue(response.headers, 'content-range'));
      if (!range || range.start !== 0) {
        throw new FatalDownloadError('Origin returned an invalid Content-Range for bytes=0-0', 'protocol_error');
      }
      if (range.total !== null) {
        return { rangesSupported: range.total > 0, totalBytes: range.total, ...common };
      }
      return { rangesSupported: false, totalBytes: null, rangesSupportedReason: 'unknown_total_size', ...common };
    }
    if (status === 200) {
      const totalBytes = parseNonNegativeInteger(headerValue(response.headers, 'content-length'));
      return { rangesSupported: false, totalBytes, rangesSupportedReason: 'range_not_satisfied', ...common };
    }
    if (status === 416) {
      const range = /^bytes\s+\*\/(\d+)$/i.exec(String(headerValue(response.headers, 'content-range') || '').trim());
      if (range && Number(range[1]) === 0) return { rangesSupported: false, totalBytes: 0, rangesSupportedReason: 'empty_file', ...common };
    }
    const retryAfterMs = retryAfterMilliseconds(response.headers);
    throw new HttpStatusError(status, retryAfterMs);
  } finally {
    response.on('error', () => {});
    response.destroy();
  }
}

function validatorForProbe(probe) {
  if (probe.strongEtag) return probe.etag;
  if (probe.lastModified) return probe.lastModified;
  return null;
}

async function readChunkIntoFile(response, fd, offset, expectedLength, signal, onWrite) {
  requireIdentity(response);
  let written = 0;
  try {
    for await (const value of response) {
      if (signal?.aborted) throw new CancelledDownload();
      const buffer = Buffer.isBuffer(value) ? value : Buffer.from(value);
      if (written + buffer.length > expectedLength) {
        throw new FatalDownloadError('Origin sent more bytes than the requested range', 'protocol_error');
      }
      let bufferOffset = 0;
      while (bufferOffset < buffer.length) {
        const count = writeSync(fd, buffer, bufferOffset, buffer.length - bufferOffset, offset + written + bufferOffset);
        if (!Number.isSafeInteger(count) || count <= 0) throw new Error('Short write to checkpoint file');
        bufferOffset += count;
      }
      written += buffer.length;
      onWrite?.(buffer.length);
    }
  } catch (error) {
    if (signal?.aborted) throw new CancelledDownload();
    throw error;
  }
  if (written !== expectedLength) {
    throw new DownloadError(`Range body was truncated (${written}/${expectedLength} bytes)`, 'truncated_body', true);
  }
  fsyncSync(fd);
}

async function downloadRangeChunk(index, meta, fd, partPath, requestUrl, baseHeaders, context) {
  const start = index * meta.chunkBytes;
  const end = Math.min(meta.totalBytes - 1, start + meta.chunkBytes - 1);
  const length = end - start + 1;
  const ifRange = context.ifRange;
  const retry = {
    ...context.retry,
    onAttempt: () => context.onChunkAttempt?.(index),
    onRetry: (info) => {
      context.onChunkRetry?.(index);
      context.retry.onRetry?.(info);
    },
  };
  return withRetries(`chunk ${index + 1}/${meta.chunksTotal}`, async () => {
    if (context.signal?.aborted) throw new CancelledDownload();
    const headers = { ...baseHeaders, range: `bytes=${start}-${end}` };
    if (ifRange) headers['if-range'] = ifRange;
    const response = await openResponse(requestUrl, headers, context);
    if (response.statusCode === 200) {
      response.on('error', () => {});
      response.destroy();
      throw new FatalDownloadError(
        'Origin ignored the byte range or the file changed mid-download; start again to restart from zero',
        'source_changed',
      );
    }
    requireStatus(response, 206);
    try {
      requireIdentity(response);
      if (responseChanged(response, meta)) {
        throw new FatalDownloadError('Origin validator changed mid-download; start again to restart from zero', 'source_changed');
      }
      const range = parseContentRange(headerValue(response.headers, 'content-range'));
      if (!range || range.start !== start || range.end !== end || range.total !== meta.totalBytes) {
        throw new FatalDownloadError(
          `Origin returned an unexpected Content-Range for chunk ${index + 1} (${headerValue(response.headers, 'content-range') || 'missing'})`,
          'protocol_error',
        );
      }
      const contentLength = parseNonNegativeInteger(headerValue(response.headers, 'content-length'));
      if (contentLength !== null && contentLength !== length) {
        throw new FatalDownloadError(
          `Origin announced ${contentLength} bytes for a ${length}-byte range`,
          'protocol_error',
        );
      }
      await readChunkIntoFile(response, fd, start, length, context.signal, (count) => context.onChunkWrite?.(index, count));
    } finally {
      response.on('error', () => {});
      response.destroy();
    }
    return length;
  }, retry);
}

async function downloadSingle(requestUrl, baseHeaders, fd, partPath, meta, context, onProgress) {
  let lastReport = 0;
  let lastReportBytes = 0;
  return withRetries('single GET', async () => {
    if (context.signal?.aborted) throw new CancelledDownload();
    ftruncateSync(fd, 0);
    const response = await openResponse(requestUrl, baseHeaders, context);
    requireStatus(response, 200);
    try {
      requireIdentity(response);
      const announced = parseNonNegativeInteger(headerValue(response.headers, 'content-length'));
      if (meta.totalBytes !== null && meta.totalBytes !== undefined && announced !== null && announced !== meta.totalBytes) {
        throw new FatalDownloadError('Origin changed Content-Length since the probe; start again', 'source_changed');
      }
      const total = meta.totalBytes ?? announced ?? null;
      let written = 0;
      for await (const value of response) {
        if (context.signal?.aborted) throw new CancelledDownload();
        const buffer = Buffer.isBuffer(value) ? value : Buffer.from(value);
        let offset = 0;
        while (offset < buffer.length) {
          const count = writeSync(fd, buffer, offset, buffer.length - offset, written + offset);
          if (!Number.isSafeInteger(count) || count <= 0) throw new Error('Short write to checkpoint file');
          offset += count;
        }
        written += buffer.length;
        if (total !== null && written > total) {
          throw new FatalDownloadError('Origin sent more bytes than Content-Length announced', 'protocol_error');
        }
        const now = Date.now();
        if (now - lastReport >= 500 || written - lastReportBytes >= MiB) {
          lastReport = now;
          lastReportBytes = written;
          onProgress(written, total ?? announced ?? null);
        }
      }
      if (total !== null && written !== total) {
        throw new DownloadError(`Download was truncated (${written}/${total} bytes)`, 'truncated_body', true);
      }
      fsyncSync(fd);
      return { written, total: total ?? written };
    } catch (error) {
      if (context.signal?.aborted) throw new CancelledDownload();
      throw error;
    } finally {
      response.on('error', () => {});
      response.destroy();
    }
  }, context.retry);
}

async function sha256File(path, signal) {
  const hash = createHash('sha256');
  for await (const buffer of createReadStream(path, { highWaterMark: MiB })) {
    if (signal?.aborted) throw new CancelledDownload();
    hash.update(buffer);
  }
  return hash.digest('hex');
}

function fsyncPath(path) {
  const fd = openSync(path, 'r+');
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

/**
 * Put the verified part file in its final place. Replacing an existing
 * destination uses a backup and restores it if placement fails; a cross-volume
 * part is first copied to a same-directory temporary file.
 */
function placePart(partPath, destination, overwrite, log) {
  const destinationDir = dirname(destination);
  mkdirSync(destinationDir, { recursive: true });
  let backup = null;
  if (existsSync(destination)) {
    if (!overwrite) throw new DestinationExistsError(destination);
    backup = `${destination}.dsh-backup-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
    renameSync(destination, backup);
  }
  let placed = false;
  try {
    try {
      renameSync(partPath, destination);
      placed = true;
    } catch (error) {
      if (error?.code !== 'EXDEV') throw error;
      const temporary = join(
        destinationDir,
        `.${basename(destination)}.dsh-part-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}`,
      );
      try {
        copyFileSync(partPath, temporary);
        fsyncPath(temporary);
        renameSync(temporary, destination);
        placed = true;
        rmSync(partPath, { force: true });
      } catch (copyError) {
        rmSync(temporary, { force: true });
        throw copyError;
      }
    }
    if (backup) {
      try {
        rmSync(backup, { force: true });
      } catch (error) {
        log(`warning: new file is in place but backup cleanup failed: ${error.message}`);
      }
      backup = null;
    }
  } catch (error) {
    if (!placed && backup) {
      try {
        renameSync(backup, destination);
      } catch {
        // Keep the backup path in the message if restoration itself fails.
        error.message += `; previous destination preserved at ${backup}`;
      }
    }
    throw error;
  }
}

function acquireLock(lockPath) {
  mkdirSync(dirname(lockPath), { recursive: true });
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const fd = openSync(lockPath, 'wx', 0o600);
      try {
        writeSync(fd, String(process.pid));
      } finally {
        closeSync(fd);
      }
      return true;
    } catch (error) {
      if (error?.code !== 'EEXIST') throw error;
      let oldPid = null;
      try {
        oldPid = Number(readFileSync(lockPath, 'utf8').trim());
      } catch {
        // Missing or malformed lock is stale.
      }
      if (Number.isInteger(oldPid) && oldPid !== process.pid && pidAlive(oldPid)) {
        throw new FatalDownloadError(`Another download worker (pid ${oldPid}) already owns this destination`, 'already_running');
      }
      rmSync(lockPath, { force: true });
    }
  }
  throw new FatalDownloadError('Could not acquire the per-destination worker lock', 'lock_failed');
}

function parseRequestArgv(argv) {
  const request = {};
  const positional = [];
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === '--request') {
      const path = argv[index + 1];
      if (!path) throw new Error('--request needs a JSON file path');
      return JSON.parse(readFileSync(path, 'utf8'));
    }
    if (arg === '--help' || arg === '-h') return { help: true };
    if (arg === '--workers') request.workers = Number(argv[++index]);
    else if (arg === '--chunk-bytes') request.chunkBytes = Number(argv[++index]);
    else if (arg === '--max-retries') request.maxRetries = Number(argv[++index]);
    else if (arg === '--sha256') request.sha256 = argv[++index];
    else if (arg === '--overwrite') request.overwrite = true;
    else if (arg === '--header') {
      const line = argv[++index] || '';
      const split = line.indexOf(':');
      if (split <= 0) throw new Error('--header expects "Name: value"');
      request.headers ||= {};
      request.headers[line.slice(0, split).trim()] = line.slice(split + 1).trim();
    } else if (arg.startsWith('--')) throw new Error(`Unknown option: ${arg}`);
    else positional.push(arg);
  }
  if (positional.length !== 2) throw new Error('Usage: download_worker.mjs <url> <destination> [options]');
  return { ...request, url: positional[0], destination: positional[1] };
}

/**
 * Run one download to a terminal checkpoint state. This function records its
 * own failures in state.json and resolves with that state; it does not reject
 * merely because the download failed or was cancelled.
 */
export async function runJob(request) {
  const settings = buildDownloadSettings(request);
  const rawDestination = typeof request?.destination === 'string' && request.destination.trim()
    ? request.destination
    : '';
  if (!rawDestination) throw new Error('destination must be a non-empty path');
  const destination = resolve(rawDestination);
  const paths = pathsForJob(settings.stateDir, destination);
  mkdirSync(paths.jobDir, { recursive: true });
  const log = (message) => appendLog(paths.logPath, message);
  let lockOwned = false;
  let fd = null;
  let state = null;
  let completed = new Set();
  let abort = new AbortController();
  let cancelPoll = null;
  let cancelled = false;
  let httpAgent = null;
  let httpsAgent = null;
  const nowIso = () => new Date().toISOString();
  // In-memory telemetry for the ranged path. active maps a chunk index to the
  // bytes kept by its current HTTP attempt; a retry replaces those bytes.
  const liveProgress = {
    active: new Map(),
    transferredBytes: 0,
    sampleAt: Date.now(),
    sampledTransferredBytes: 0,
    recentBytesPerSecond: 0,
    lastFlushAt: 0,
    downloadStartedMs: Date.now(),
    retryCount: 0,
  };
  const writeState = () => {
    state.updatedAt = nowIso();
    state.completed = [...completed].sort((a, b) => a - b);
    writeJsonAtomic(paths.statePath, state);
  };
  const flushLiveProgress = (force = false) => {
    if (!state || state.mode !== 'ranged' || state.status !== 'downloading') return;
    const now = Date.now();
    const elapsedSeconds = (now - liveProgress.sampleAt) / 1000;
    if (elapsedSeconds >= 0.25) {
      const instant = (liveProgress.transferredBytes - liveProgress.sampledTransferredBytes) / elapsedSeconds;
      liveProgress.recentBytesPerSecond = liveProgress.recentBytesPerSecond > 0
        ? liveProgress.recentBytesPerSecond * 0.65 + instant * 0.35
        : instant;
      liveProgress.sampleAt = now;
      liveProgress.sampledTransferredBytes = liveProgress.transferredBytes;
    }
    if (!force && now - liveProgress.lastFlushAt < PROGRESS_FLUSH_MS) return;
    let activeBytes = 0;
    for (const bytes of liveProgress.active.values()) activeBytes += bytes;
    const total = Number.isFinite(state.totalBytes) ? state.totalBytes : null;
    const received = state.completedBytes + activeBytes;
    state.activeChunks = liveProgress.active.size;
    state.receivedBytes = total === null ? received : Math.min(total, received);
    state.bytesThisRun = liveProgress.transferredBytes;
    state.speedBytesPerSecond = Math.round(liveProgress.recentBytesPerSecond);
    state.averageBytesPerSecond = Math.round(liveProgress.transferredBytes / Math.max(0.001, (now - liveProgress.downloadStartedMs) / 1000));
    const remaining = total === null ? null : Math.max(0, total - state.receivedBytes);
    state.etaSeconds = remaining !== null && liveProgress.recentBytesPerSecond >= 1
      ? Math.round(remaining / liveProgress.recentBytesPerSecond)
      : null;
    state.lastProgressAt = new Date(now).toISOString();
    state.message = `Downloading chunks ${state.chunksDone}/${state.chunksTotal} · ${total ? (state.receivedBytes / total * 100).toFixed(1) : '?'}%`;
    writeState();
    liveProgress.lastFlushAt = now;
  };
  try {
    const oldState = readJson(paths.statePath);
    lockOwned = acquireLock(paths.lockPath);
    rmSync(paths.cancelPath, { force: true });
    if (oldState?.status === 'completed' && !request.overwrite && statOrNull(destination)?.isFile()) {
      const existing = { ...oldState, already_completed: true, pid: null, updatedAt: nowIso() };
      writeJsonAtomic(paths.statePath, existing);
      return existing;
    }
    const existingDestination = statOrNull(destination);
    if (existingDestination) {
      if (!request.overwrite) throw new DestinationExistsError(destination);
      if (!existingDestination.isFile()) throw new FatalDownloadError('Destination exists and is not a regular file', 'destination_not_file');
    }
    if (!['http:', 'https:'].includes((() => { try { return new URL(String(request.url)).protocol; } catch { return ''; } })())) {
      throw new FatalDownloadError('url must be a valid http:// or https:// URL', 'invalid_url');
    }
    const expectedSha256 = request.sha256 ? String(request.sha256).toLowerCase() : null;
    if (expectedSha256 && !/^[a-f0-9]{64}$/.test(expectedSha256)) {
      throw new FatalDownloadError('sha256 must be exactly 64 hexadecimal characters', 'invalid_sha256');
    }
    const startedAt = nowIso();
    state = {
      version: VERSION,
      jobId: paths.jobId,
      status: 'starting',
      pid: process.pid,
      url: sanitizeUrl(request.url),
      destination,
      destinationKey: destinationKey(destination),
      startedAt,
      updatedAt: startedAt,
      completedAt: null,
      mode: 'probing',
      workers: settings.workers,
      effectiveWorkers: 0,
      chunkBytes: settings.chunkBytes,
      maxRetries: settings.maxRetries,
      totalBytes: null,
      completedBytes: 0,
      chunksTotal: 0,
      chunksDone: 0,
      completed: [],
      bytesThisRun: 0,
      receivedBytes: 0,
      activeChunks: 0,
      speedBytesPerSecond: 0,
      etaSeconds: null,
      retryCount: 0,
      lastProgressAt: null,
      resumedBytes: 0,
      averageBytesPerSecond: 0,
      rangesSupported: null,
      resumable: false,
      etag: null,
      lastModified: null,
      expectedSha256,
      actualSha256: null,
      overwrite: Boolean(request.overwrite),
      error: null,
      errorCode: null,
      message: 'Probing the download origin',
    };
    writeState();
    log(`worker started pid=${process.pid} job=${paths.jobId} workers=${settings.workers} chunkBytes=${settings.chunkBytes}`);

    const { requestUrl, headers } = buildRequestHeaders(request.headers, request.url);
    httpAgent = new http.Agent({ keepAlive: true, maxSockets: Math.max(4, settings.workers + 2), maxFreeSockets: 2 });
    httpsAgent = new https.Agent({ keepAlive: true, maxSockets: Math.max(4, settings.workers + 2), maxFreeSockets: 2 });
    cancelPoll = setInterval(() => {
      if (!cancelled && existsSync(paths.cancelPath)) {
        cancelled = true;
        abort.abort();
      }
    }, 200);
    cancelPoll.unref?.();
    const context = {
      signal: abort.signal,
      httpAgent,
      httpsAgent,
      retry: {
        maxRetries: settings.maxRetries,
        retryBaseMs: settings.retryBaseMs,
        signal: abort.signal,
        log,
        onRetry: ({ label, error, waitMs }) => {
          liveProgress.retryCount += 1;
          state.retryCount = liveProgress.retryCount;
          state.message = `${label} interrupted; retrying in ${Math.ceil(waitMs / 1000)}s: ${String(error?.message || error).slice(0, 160)}`;
          try { writeState(); } catch { /* progress writes are best-effort */ }
        },
      },
    };
    const checkCancelled = () => {
      if (cancelled || existsSync(paths.cancelPath)) {
        cancelled = true;
        if (!abort.signal.aborted) abort.abort();
        throw new CancelledDownload();
      }
    };
    checkCancelled();
    const probe = await withRetries('probe', async () => {
      checkCancelled();
      return probeSource(requestUrl, headers, context);
    }, context.retry);
    checkCancelled();
    log(`probe: status=ok totalBytes=${probe.totalBytes} rangesSupported=${probe.rangesSupported} strongEtag=${probe.strongEtag} lastModified=${Boolean(probe.lastModified)}`);

    if (probe.rangesSupported && probe.totalBytes > 0) {
      const chunksTotal = Math.ceil(probe.totalBytes / settings.chunkBytes);
      const sameRemote = Boolean(oldState && oldState.rangesSupported && oldState.totalBytes === probe.totalBytes
        && oldState.chunkBytes === settings.chunkBytes
        && oldState.etag === probe.etag && oldState.lastModified === probe.lastModified);
      const forceFresh = !oldState || oldState.status === 'completed' || oldState.errorCode === 'integrity_mismatch'
        || Boolean(oldState.expectedSha256) !== Boolean(expectedSha256)
        || (oldState.expectedSha256 && oldState.expectedSha256 !== expectedSha256);
      const probeResumable = Boolean(probe.strongEtag || probe.lastModified);
      let oldPartSize = statOrNull(paths.partPath)?.size ?? -1;
      let reusable = !forceFresh && sameRemote && probeResumable && oldState.resumable && oldPartSize === probe.totalBytes;
      if (reusable) {
        completed = new Set((oldState.completed || []).filter((index) => Number.isInteger(index) && index >= 0 && index < chunksTotal));
        state.firstStartedAt ||= oldState.firstStartedAt || oldState.startedAt;
      }
      const resumedBytes = Math.min(probe.totalBytes, completed.size * settings.chunkBytes);
      if (reusable && completed.size > 0) state.firstStartedAt ||= oldState.firstStartedAt || oldState.startedAt;
      const wasResumed = reusable && completed.size > 0;
      // Truncate a non-reusable part before reopening so a failed earlier
      // single-stream attempt can never leak into a ranged download.
      if (!reusable && existsSync(paths.partPath)) {
        const resetFd = openSync(paths.partPath, 'r+');
        try { ftruncateSync(resetFd, 0); } finally { closeSync(resetFd); }
      }
      fd = openSync(paths.partPath, existsSync(paths.partPath) ? 'r+' : 'w+', 0o600);
      if (!reusable) completed = new Set();
      ftruncateSync(fd, probe.totalBytes);
      const downloadStartedMs = Date.now();
      Object.assign(liveProgress, {
        active: new Map(),
        transferredBytes: 0,
        sampleAt: downloadStartedMs,
        sampledTransferredBytes: 0,
        recentBytesPerSecond: 0,
        lastFlushAt: 0,
        downloadStartedMs,
      });
      Object.assign(state, {
        status: 'downloading', mode: 'ranged', totalBytes: probe.totalBytes, chunksTotal,
        chunksDone: completed.size, completedBytes: resumedBytes, resumedBytes, bytesThisRun: 0,
        receivedBytes: resumedBytes, activeChunks: 0, speedBytesPerSecond: 0, etaSeconds: null,
        lastProgressAt: null, retryCount: liveProgress.retryCount,
        effectiveWorkers: Math.min(settings.workers, Math.max(1, chunksTotal - completed.size)),
        rangesSupported: true, resumable: probeResumable, etag: probe.etag, lastModified: probe.lastModified,
        message: wasResumed ? `Resuming with ${completed.size}/${chunksTotal} chunks already verified` : 'Downloading with concurrent byte ranges',
      });
      state.firstStartedAt ||= startedAt;
      context.ifRange = validatorForProbe(probe);
      context.onChunkAttempt = (index) => {
        liveProgress.active.set(index, 0);
        flushLiveProgress(true);
      };
      context.onChunkWrite = (index, count) => {
        liveProgress.active.set(index, (liveProgress.active.get(index) || 0) + count);
        liveProgress.transferredBytes += count;
        flushLiveProgress(false);
      };
      context.onChunkRetry = (index) => {
        liveProgress.active.delete(index);
        flushLiveProgress(true);
      };
      context.onChunkDone = (index) => {
        liveProgress.active.delete(index);
      };
      writeState();
      if (wasResumed) log(`resume: ${completed.size}/${chunksTotal} chunks already complete (${resumedBytes} bytes)`);
      let nextIndex = 0;
      let fatalError = null;
      const runWorker = async () => {
        while (!fatalError) {
          checkCancelled();
          const index = nextIndex;
          nextIndex += 1;
          if (index >= chunksTotal) return;
          if (completed.has(index)) continue;
          const length = await downloadRangeChunk(index, {
            chunkBytes: settings.chunkBytes, chunksTotal, totalBytes: probe.totalBytes,
            etag: probe.etag, lastModified: probe.lastModified,
          }, fd, paths.partPath, requestUrl, headers, context);
          completed.add(index);
          context.onChunkDone(index);
          state.chunksDone = completed.size;
          state.completedBytes = Math.min(probe.totalBytes, completed.size * settings.chunkBytes);
          state.message = `Downloading ${completed.size}/${chunksTotal} chunks`;
          flushLiveProgress(true);
        }
      };
      const active = Math.min(settings.workers, Math.max(1, chunksTotal - completed.size));
      const workers = Array.from({ length: active }, async () => {
        try { await runWorker(); } catch (error) { fatalError ||= error; abort.abort(); }
      });
      await Promise.all(workers);
      if (fatalError) throw fatalError;
      checkCancelled();
      if (completed.size !== chunksTotal) throw new DownloadError('Download ended before all chunks completed', 'incomplete_download', true);
      state.completedBytes = probe.totalBytes;
      state.chunksDone = chunksTotal;
      state.receivedBytes = probe.totalBytes;
      state.activeChunks = 0;
      state.speedBytesPerSecond = 0;
      state.etaSeconds = null;
      state.message = 'All chunks reached disk; verifying';
    } else {
      const reason = probe.rangesSupportedReason || (probe.rangesSupported ? 'zero_length_file' : 'range_not_satisfied');
      if (probe.totalBytes === 0 || probe.rangesSupportedReason === 'empty_file') {
        fd = openSync(paths.partPath, 'w+', 0o600);
        ftruncateSync(fd, 0);
        Object.assign(state, {
          status: 'downloading', mode: 'single', effectiveWorkers: 1, totalBytes: 0, completedBytes: 0,
          chunksTotal: 0, chunksDone: 0, rangesSupported: false, resumable: false,
          etag: probe.etag, lastModified: probe.lastModified, message: 'Empty file; verifying',
        });
        state.firstStartedAt ||= startedAt;
        writeState();
      } else {
        const downloadStartedMs = Date.now();
        fd = openSync(paths.partPath, 'w+', 0o600);
        ftruncateSync(fd, 0);
        completed = new Set();
        Object.assign(state, {
          status: 'downloading', mode: 'single', effectiveWorkers: 1, totalBytes: probe.totalBytes,
          completedBytes: 0, chunksTotal: probe.totalBytes > 0 ? Math.ceil(probe.totalBytes / settings.chunkBytes) : 0,
          chunksDone: 0, rangesSupported: false, resumable: false, etag: probe.etag, lastModified: probe.lastModified,
          receivedBytes: 0, activeChunks: probe.totalBytes > 0 ? 1 : 0, speedBytesPerSecond: 0, etaSeconds: null,
          lastProgressAt: null, retryCount: liveProgress.retryCount,
          rangesSupportedReason: reason,
          message: reason === 'unknown_total_size'
            ? 'Origin supports ranges but not a known total size; falling back to a single GET (not resumable)'
            : 'Origin did not satisfy byte ranges; falling back to a single GET (not resumable)',
        });
        state.firstStartedAt ||= startedAt;
        writeState();
        log(`single fallback: ${state.message}`);
        let singleReportedAt = downloadStartedMs;
        let singleReportedBytes = 0;
        let singleSmoothedBytesPerSecond = 0;
        const result = await downloadSingle(
          requestUrl, headers, fd, paths.partPath,
          { totalBytes: probe.totalBytes },
          context,
          (written, total) => {
            state.bytesThisRun = written;
            state.completedBytes = written;
            state.receivedBytes = written;
            state.activeChunks = total !== null && written >= total ? 0 : 1;
            if (total !== null) state.totalBytes = total;
            const now = Date.now();
            if (written < singleReportedBytes) {
              singleReportedAt = now;
              singleReportedBytes = 0;
              singleSmoothedBytesPerSecond = 0;
            }
            const elapsed = (now - singleReportedAt) / 1000;
            if (elapsed >= 0.25 && written > singleReportedBytes) {
              const instant = (written - singleReportedBytes) / elapsed;
              singleSmoothedBytesPerSecond = singleSmoothedBytesPerSecond > 0
                ? singleSmoothedBytesPerSecond * 0.65 + instant * 0.35
                : instant;
              singleReportedAt = now;
              singleReportedBytes = written;
            }
            state.speedBytesPerSecond = Math.round(singleSmoothedBytesPerSecond);
            state.etaSeconds = total !== null && singleSmoothedBytesPerSecond >= 1
              ? Math.round(Math.max(0, total - written) / singleSmoothedBytesPerSecond)
              : null;
            state.lastProgressAt = nowIso();
            state.averageBytesPerSecond = Math.round(written / Math.max(0.001, (now - downloadStartedMs) / 1000));
            state.message = `Single-stream download: ${written} bytes received (not resumable)`;
            writeState();
          },
        );
        state.totalBytes = result.total;
        state.completedBytes = result.written;
        state.bytesThisRun = result.written;
        state.chunksTotal = result.total > 0 ? Math.ceil(result.total / settings.chunkBytes) : 0;
        state.receivedBytes = result.written;
        state.activeChunks = 0;
        state.speedBytesPerSecond = 0;
        state.etaSeconds = null;
        state.message = 'Single-stream body complete; verifying';
      }
    }

    checkCancelled();
    Object.assign(state, {
      status: 'verifying', effectiveWorkers: 0, activeChunks: 0, speedBytesPerSecond: 0, etaSeconds: null,
      message: 'Verifying size and checksum',
    });
    writeState();
    if (fd !== null) {
      fsyncSync(fd);
      closeSync(fd);
      fd = null;
    }
    const partStat = statSync(paths.partPath);
    if (state.totalBytes === null || partStat.size !== state.totalBytes) {
      throw new FatalDownloadError(
        `Checkpoint size mismatch (${partStat.size} bytes on disk, ${state.totalBytes ?? 'unknown'} expected)`,
        'size_mismatch',
      );
    }
    if (expectedSha256) {
      state.message = 'Computing SHA-256';
      writeState();
      state.actualSha256 = await sha256File(paths.partPath, abort.signal);
      if (state.actualSha256 !== expectedSha256) {
        const error = new FatalDownloadError(
          `SHA-256 mismatch: expected ${expectedSha256}, got ${state.actualSha256}. Partial data is kept; the next start resets it.`,
          'integrity_mismatch',
        );
        throw error;
      }
    }
    checkCancelled();
    placePart(paths.partPath, destination, Boolean(request.overwrite), log);
    const finishedAt = nowIso();
    Object.assign(state, {
      status: 'completed', pid: null, completedAt: finishedAt, updatedAt: finishedAt,
      effectiveWorkers: 0, completedBytes: state.totalBytes, chunksDone: state.chunksTotal,
      receivedBytes: state.totalBytes, activeChunks: 0, speedBytesPerSecond: 0, etaSeconds: null,
      message: 'Download complete',
      averageBytesPerSecond: Math.round(state.bytesThisRun / Math.max(0.001, (Date.now() - Date.parse(state.startedAt)) / 1000)),
    });
    writeState();
    log(`completed destination=${destination} bytes=${state.totalBytes}`);
    return state;
  } catch (error) {
    const wasCancelled = error instanceof CancelledDownload || cancelled;
    if (state) {
      state.pid = null;
      state.activeChunks = 0;
      state.speedBytesPerSecond = 0;
      state.etaSeconds = null;
      state.receivedBytes = state.completedBytes;
      state.status = wasCancelled ? 'cancelled' : 'failed';
      state.errorCode = wasCancelled ? 'cancelled' : (error?.code && typeof error.code === 'string' ? error.code : 'download_failed');
      state.error = wasCancelled ? null : String(error?.message || error);
      state.message = wasCancelled
        ? 'Download cancelled; completed ranged chunks are kept for resume'
        : `Download failed: ${state.error}`;
      if (state.status === 'cancelled') state.cancelledAt = nowIso();
      if (state.status === 'failed') state.failedAt = nowIso();
      try { writeState(); } catch (writeError) {
        log(`could not persist terminal state: ${writeError.message}`);
      }
    }
    log(`${wasCancelled ? 'cancelled' : 'failed'} code=${error?.code || 'unknown'} message=${error?.message || error}`);
    if (error?.code === 'already_running' || !state) throw error;
    return state;
  } finally {
    if (cancelPoll) clearInterval(cancelPoll);
    if (fd !== null) {
      try { closeSync(fd); } catch { /* already closed */ }
    }
    httpAgent?.destroy();
    httpsAgent?.destroy();
    if (lockOwned) {
      try { rmSync(paths.lockPath, { force: true }); } catch { /* stale lock is detected by pid */ }
    }
  }
}

const isMain = process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href;
if (isMain) {
  let requestPath = null;
  try {
    const argv = process.argv.slice(2);
    if (argv[0] === '--request') requestPath = argv[1] || null;
    const request = parseRequestArgv(argv);
    // The request may contain Authorization/Cookie headers. Consume it once
    // and do not leave a second plaintext copy beside the checkpoint.
    if (requestPath) rmSync(requestPath, { force: true });
    if (request.help) {
      process.stdout.write('Usage: download_worker.mjs <url> <destination> [--workers N] [--chunk-bytes N] [--max-retries N] [--sha256 HEX] [--overwrite] [--header "Name: value"]\n');
    } else {
      const finalState = await runJob(request);
      process.stdout.write(`${JSON.stringify(finalState, null, 2)}\n`);
      process.exitCode = finalState.status === 'completed' || finalState.status === 'cancelled' ? 0 : 1;
    }
  } catch (error) {
    process.stderr.write(`${error?.message || error}\n`);
    process.exitCode = 1;
  }
}
