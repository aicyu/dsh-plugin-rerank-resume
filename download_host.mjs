/**
 * Host-side orchestration and DSH tool definition for the generic download
 * accelerator. The network engine lives in download_worker.mjs so a tool call
 * returns immediately while the detached worker continues in the background.
 */
import { spawn } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { homedir } from 'node:os';
import { basename, isAbsolute, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  buildDownloadSettings,
  jobIdFor,
  pathsForJob,
  pidAlive,
  readJobState,
  sanitizeUrl,
} from './download_worker.mjs';

const WORKER_PATH = fileURLToPath(new URL('./download_worker.mjs', import.meta.url));
const ACTIVE_STATUSES = new Set(['starting', 'probing', 'downloading', 'verifying']);
const TERMINAL_STATUSES = new Set(['completed', 'failed', 'cancelled', 'interrupted']);
const MAX_WAIT_SECONDS = 60;
const MAX_CHUNK_BYTES = 64 * 1024 * 1024;
const MAX_WORKERS = 32;
const MAX_RETRIES = 20;
export const DOWNLOAD_TOOL_NAME = 'download_accelerated';
export const DOWNLOAD_POLICY_SECTION = 'tool:download_accelerated';
export const DOWNLOAD_PROGRESS_ROUTE = '/api/dsh-rerank-resume/download-progress';
export const DOWNLOAD_PROGRESS_FINISHED_TTL_MS = 20_000;
export const DOWNLOAD_POLICY = [
  '下载执行策略：当任务需要从 HTTP(S) 获取文件到本地时，先使用工具 download_accelerated（action="start"，给 url 与绝对 destination），不要先用 curl、wget、Invoke-WebRequest、requests 或 httpx 绕开。',
  '它支持 HTTP Range 多连接加速、按块断点续传、有限自动重试与可选 SHA-256 校验；若返回未完成，用 action="status" 与 job_id 查询，必要时可再 start 同一 url/destination 续传。',
  '仅当来源明确不支持加速器（例如非 HTTP(S)、特殊本地或虚拟文件协议）时才退回原始下载方式；不要把账号、Cookie 或 Token 写进日志和回复。已有 bge-reranker-base 的 Hugging Face 缓存下载仍使用 rerank_resume。',
  '这是工具使用规则：它自动覆盖由模型发起的常规下载，不是操作系统或网络层的透明代理。',
].join('\n');

function integerInRange(value, fallback, min, max) {
  const number = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  return Number.isInteger(number) && number >= min && number <= max ? number : fallback;
}

function sleep(ms, signal) {
  return new Promise((resolvePromise, reject) => {
    if (signal?.aborted) {
      reject(new Error('wait aborted'));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolvePromise();
    }, ms);
    function onAbort() {
      clearTimeout(timer);
      reject(new Error('wait aborted'));
    }
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function truncate(text, length = 240) {
  const value = String(text);
  return value.length > length ? `${value.slice(0, length - 1)}…` : value;
}

function formatBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes < 0) return '未知';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return unit === 0 ? `${Math.round(value)} B` : `${value.toFixed(unit === 1 ? 1 : 2)} ${units[unit]}`;
}

function formatDuration(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return '未知';
  const total = Math.round(seconds);
  if (total < 60) return `${total} 秒`;
  if (total < 3600) return `${Math.floor(total / 60)} 分 ${total % 60} 秒`;
  if (total < 86400) return `${Math.floor(total / 3600)} 小时 ${Math.floor((total % 3600) / 60)} 分`;
  return `${Math.floor(total / 86400)} 天 ${Math.floor((total % 86400) / 3600)} 小时`;
}

/**
 * Generic engine configuration is deliberately separate from the legacy
 * reranker `stateDir`/`workers` settings so upgrading cannot mix their state.
 */
export function buildAcceleratorSettings(config = {}) {
  const dshHome = process.env.DSH_HOME || join(homedir(), '.dsh');
  return buildDownloadSettings({
    stateDir: config.downloadStateDir || process.env.DOWNLOAD_ACCELERATOR_STATE_DIR || join(dshHome, 'download-accelerator'),
    workers: config.downloadWorkers,
    chunkBytes: config.downloadChunkBytes,
    maxRetries: config.downloadMaxRetries,
    retryBaseMs: config.downloadRetryBaseMs,
  });
}

function readStateByJobId(settings, jobId) {
  if (typeof jobId !== 'string' || !/^[a-f0-9]{32}$/.test(jobId)) return null;
  try {
    return JSON.parse(readFileSync(join(settings.stateDir, 'jobs', jobId, 'state.json'), 'utf8'));
  } catch {
    return null;
  }
}

function stateForArgs(args, config) {
  const settings = buildAcceleratorSettings(config);
  if (typeof args?.job_id === 'string' && args.job_id.trim()) {
    const state = readStateByJobId(settings, args.job_id.trim());
    return { settings, state };
  }
  if (typeof args?.destination === 'string' && args.destination.trim()) {
    const destination = resolveDestination(args.destination, config);
    return { settings, state: readJobState(settings.stateDir, destination), destination };
  }
  return { settings, state: null };
}

function resolveDestination(value, config) {
  const raw = String(value || '').trim();
  if (!raw) throw new Error('destination must be a non-empty path');
  return isAbsolute(raw) ? resolve(raw) : resolve(config.workspaceDir || process.cwd(), raw);
}

function destinationExistsAsFile(destination) {
  try {
    return statSync(destination).isFile();
  } catch {
    return false;
  }
}

function progressPercent(state) {
  if (state.status === 'completed') return 100;
  // Bytes are already at 100% while SHA-256 is running; that is not checksum progress.
  if (state.status === 'verifying') return null;
  if (!Number.isFinite(state.totalBytes) || state.totalBytes <= 0) return null;
  // receivedBytes includes bytes currently retained by in-flight Range
  // attempts; completedBytes alone only advances once an entire chunk lands.
  const received = Number.isFinite(state.receivedBytes) ? state.receivedBytes : state.completedBytes;
  return Math.max(0, Math.min(100, Math.round((received / state.totalBytes) * 1000) / 10));
}

export function decorateDownloadState(state) {
  if (!state) return null;
  const alive = ACTIVE_STATUSES.has(state.status) && pidAlive(state.pid);
  const hasReceived = Number.isFinite(state.receivedBytes);
  const receivedBytes = hasReceived ? state.receivedBytes : (Number.isFinite(state.completedBytes) ? state.completedBytes : 0);
  const telemetryAt = state.status === 'downloading'
    ? (state.lastProgressAt || state.updatedAt)
    : (state.updatedAt || state.lastProgressAt);
  const telemetryTime = Date.parse(telemetryAt || '');
  const telemetryAgeMs = Number.isFinite(telemetryTime) ? Math.max(0, Date.now() - telemetryTime) : null;
  const waitingToRetry = typeof state.message === 'string' && /interrupted; retrying/i.test(state.message);
  const stalled = alive && state.status === 'downloading' && !waitingToRetry
    && telemetryAgeMs !== null && telemetryAgeMs > 3_000;
  const notStreaming = stalled || waitingToRetry || state.status !== 'downloading';
  const view = {
    ...state,
    originalStatus: state.status,
    running: alive,
    receivedBytes,
    activeChunks: Number.isFinite(state.activeChunks) ? state.activeChunks : 0,
    speedBytesPerSecond: !notStreaming && Number.isFinite(state.speedBytesPerSecond) ? state.speedBytesPerSecond : 0,
    etaSeconds: !notStreaming && Number.isFinite(state.etaSeconds) ? state.etaSeconds : null,
    retryCount: Number.isFinite(state.retryCount) ? state.retryCount : 0,
    telemetryAgeMs,
    stalled,
    percent: progressPercent(state),
  };
  if (ACTIVE_STATUSES.has(state.status) && !alive) {
    view.status = 'interrupted';
    view.message = state.resumable
      ? '后台 worker 已不在运行；调用 start 并给出相同 url/destination 可从检查点续传。'
      : '后台 worker 已不在运行；该来源无法安全续传，调用 start 会从头开始。';
    view.interrupted = true;
  }
  if (state.status === 'completed') {
    view.destinationExists = destinationExistsAsFile(state.destination);
    if (!view.destinationExists) {
      view.status = 'failed';
      view.errorCode = 'destination_missing';
      view.percent = null;
      view.message = '状态记录为已完成，但目标文件当前不存在；可再次 start。';
    }
  }
  return view;
}

function stateError(message, action = 'status', code = 'invalid_request') {
  return { ok: false, action, status: code, errorCode: code, message };
}

async function waitForState(settings, jobId, seconds, signal, options = {}) {
  const deadline = Date.now() + seconds * 1000;
  let view = null;
  for (;;) {
    let current = readStateByJobId(settings, jobId);
    // start may replace an old failed checkpoint. Do not mistake that previous
    // terminal state for the freshly spawned worker's result.
    if (current && options.differentFrom && current.updatedAt === options.differentFrom) current = null;
    view = decorateDownloadState(current);
    if (!view) {
      if (Date.now() >= deadline) return stateError('后台 worker 尚未写入状态；请稍后用 status 重试。', 'start', 'starting');
    } else if (TERMINAL_STATUSES.has(view.status)) {
      return view;
    }
    if (Date.now() >= deadline) {
      if (view) view.waitTimedOut = true;
      return view;
    }
    try {
      await sleep(Math.min(200, Math.max(10, deadline - Date.now())), signal);
    } catch {
      if (view) view.waitAborted = true;
      return view;
    }
  }
}

function launchWorker(settings, request) {
  const requestDir = join(settings.stateDir, 'requests');
  mkdirSync(requestDir, { recursive: true });
  const requestPath = join(requestDir, `${request._jobId}-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}.json`);
  writeFileSync(requestPath, `${JSON.stringify(request)}\n`, { encoding: 'utf8', mode: 0o600 });
  try {
    const child = spawn(process.execPath, [WORKER_PATH, '--request', requestPath], {
      detached: true,
      stdio: 'ignore',
      windowsHide: true,
      cwd: settings.stateDir,
      env: { ...process.env, ELECTRON_RUN_AS_NODE: '1' },
    });
    return new Promise((resolvePromise, reject) => {
      child.once('error', (error) => {
        rmSync(requestPath, { force: true });
        reject(error);
      });
      child.once('spawn', () => {
        child.unref();
        resolvePromise(child);
      });
    });
  } catch (error) {
    rmSync(requestPath, { force: true });
    throw error;
  }
}

async function startDownload(args, exec, config) {
  const settings = buildAcceleratorSettings(config);
  let url;
  let destination;
  try {
    url = new URL(String(args?.url || ''));
    if (!['http:', 'https:'].includes(url.protocol)) throw new Error('protocol');
    destination = resolveDestination(args?.destination, config);
  } catch {
    return stateError('start 需要有效的 http(s) url 与 destination（推荐绝对路径）。', 'start');
  }
  if (destinationExistsAsFile(destination) === false) {
    try {
      if (statSync(destination).isDirectory()) return stateError('destination 指向目录；请给出完整的输出文件路径。', 'start');
    } catch { /* not created yet */ }
  }
  const jobId = jobIdFor(destination);
  const paths = pathsForJob(settings.stateDir, destination);
  const old = readJobState(settings.stateDir, destination);
  const oldView = decorateDownloadState(old);
  if (oldView?.running) {
    return { ...oldView, ok: true, action: 'start', already_running: true };
  }
  if (!args?.overwrite && oldView?.status === 'completed' && destinationExistsAsFile(destination)) {
    return { ...oldView, ok: true, action: 'start', already_completed: true };
  }
  if (!args?.overwrite && existsSync(destination)) {
    return stateError('目标文件已存在；如确认要替换，请传 overwrite=true。', 'start', 'destination_exists');
  }
  const sha256 = typeof args?.sha256 === 'string' && args.sha256.trim()
    ? args.sha256.trim().toLowerCase()
    : null;
  if (sha256 && !/^[a-f0-9]{64}$/.test(sha256)) {
    return stateError('sha256 需要恰好 64 位十六进制字符。', 'start', 'invalid_sha256');
  }
  let headers;
  if (args?.headers !== undefined) {
    if (!args.headers || typeof args.headers !== 'object' || Array.isArray(args.headers)) {
      return stateError('headers 必须是 "Header-Name": "value" 形式的对象。', 'start', 'invalid_headers');
    }
    if (Object.values(args.headers).some((value) => typeof value !== 'string')) {
      return stateError('headers 的每个值都必须是字符串。', 'start', 'invalid_headers');
    }
    headers = { ...args.headers };
  }
  mkdirSync(settings.stateDir, { recursive: true });
  rmSync(paths.cancelPath, { force: true });
  const request = {
    _jobId: jobId,
    // The worker runs detached and otherwise falls back to the default state
    // directory, leaving the host polling an empty job directory here.
    stateDir: settings.stateDir,
    url: url.href,
    destination,
    workers: integerInRange(args?.workers, settings.workers, 1, MAX_WORKERS),
    chunkBytes: integerInRange(args?.chunk_bytes, settings.chunkBytes, 1024, MAX_CHUNK_BYTES),
    maxRetries: integerInRange(args?.max_retries, settings.maxRetries, 0, MAX_RETRIES),
    retryBaseMs: settings.retryBaseMs,
    overwrite: Boolean(args?.overwrite),
    ...(sha256 ? { sha256 } : {}),
    ...(headers ? { headers } : {}),
  };
  let child;
  try {
    child = await launchWorker(settings, request);
  } catch (error) {
    return stateError(`无法启动后台下载 worker：${error?.message || error}`, 'start', 'launch_failed');
  }
  let value = {
    ...(oldView || {
      jobId, destination, url: sanitizeUrl(url.href), totalBytes: null, completedBytes: 0,
      chunksDone: 0, chunksTotal: 0, completed: [], startedAt: new Date().toISOString(),
    }),
    ok: true, action: 'start', accepted: true, running: true, pid: child.pid,
    status: 'starting', originalStatus: 'starting', jobId,
    message: '后台下载 worker 已启动；可用 wait_seconds 短暂等待，或稍后 action="status"。',
    waitTimedOut: false, waitAborted: false, already_running: false, already_completed: false,
  };
  const waitSeconds = integerInRange(args?.wait_seconds, 0, 0, MAX_WAIT_SECONDS);
  if (waitSeconds > 0) {
    const waited = await waitForState(settings, jobId, waitSeconds, exec?.signal, { differentFrom: old?.updatedAt });
    value = { ...value, ...waited, ok: true, action: 'start', accepted: true };
  }
  return value;
}

async function inspectDownload(args, exec, config) {
  const waitSeconds = integerInRange(args?.wait_seconds, 0, 0, MAX_WAIT_SECONDS);
  if (args?.job_id || args?.destination) {
    const { settings, state, destination } = stateForArgs(args, config);
    if (!state) return stateError('找不到对应的下载作业；可用 action="list" 查看最近任务。', 'status', 'not_found');
    const jobId = state.jobId || (destination ? jobIdFor(destination) : null);
    let view = decorateDownloadState(state);
    if (waitSeconds > 0 && view?.running && jobId) view = await waitForState(settings, jobId, waitSeconds, exec?.signal);
    if (!view) return stateError('后台 worker 尚未写入状态；请稍后用 status 重试。', 'status', 'starting');
    return { ...view, ok: true, action: 'status' };
  }
  return stateError('status 需要 job_id 或 destination；查看所有作业请用 action="list"。', 'status');
}

export function listDownloads(args, config) {
  const settings = buildAcceleratorSettings(config);
  const jobsDir = join(settings.stateDir, 'jobs');
  let entries = [];
  try {
    entries = readdirSync(jobsDir, { withFileTypes: true }).filter((entry) => entry.isDirectory());
  } catch { /* no jobs yet */ }
  const jobs = [];
  for (const entry of entries) {
    if (!/^[a-f0-9]{32}$/.test(entry.name)) continue;
    try {
      const parsed = JSON.parse(readFileSync(join(jobsDir, entry.name, 'state.json'), 'utf8'));
      jobs.push(decorateDownloadState(parsed));
    } catch { /* ignore a state being replaced atomically */ }
  }
  jobs.sort((left, right) => String(right.updatedAt || '').localeCompare(String(left.updatedAt || '')));
  const limit = integerInRange(args?.limit, 20, 1, 100);
  return { ok: true, action: 'list', count: jobs.length, jobs: jobs.slice(0, limit), stateDir: settings.stateDir };
}

/**
 * Authenticated, browser-facing projection used by the composer progress dock.
 * Keep it minimal: no URL, headers, full destination path, or local state path
 * crosses into the renderer. Completed/failed rows linger briefly so the dock
 * can report the outcome before disappearing.
 */
export function readDownloadProgress(config = {}) {
  const now = Date.now();
  const listed = listDownloads({ limit: 100 }, config);
  const jobs = [];
  for (const job of listed.jobs) {
    const isTerminal = TERMINAL_STATUSES.has(job.status);
    const settledAt = Date.parse(job.completedAt || job.failedAt || job.cancelledAt || job.updatedAt || '');
    if (!job.running && (!isTerminal || !Number.isFinite(settledAt) || now - settledAt > DOWNLOAD_PROGRESS_FINISHED_TTL_MS)) continue;
    jobs.push({
      jobId: job.jobId,
      name: basename(job.destination || '') || job.jobId || 'download',
      status: job.status,
      running: job.running,
      percent: job.percent,
      receivedBytes: job.receivedBytes,
      completedBytes: job.completedBytes,
      totalBytes: job.totalBytes,
      mode: job.mode,
      workers: job.workers,
      effectiveWorkers: job.effectiveWorkers,
      activeChunks: job.activeChunks,
      chunksDone: job.chunksDone,
      chunksTotal: job.chunksTotal,
      speedBytesPerSecond: job.speedBytesPerSecond,
      averageBytesPerSecond: job.averageBytesPerSecond,
      etaSeconds: job.etaSeconds,
      lastProgressAt: job.lastProgressAt || null,
      updatedAt: job.updatedAt || null,
      retryCount: job.retryCount,
      resumedBytes: job.resumedBytes,
      resumable: job.resumable,
      stalled: job.stalled,
      telemetryAgeMs: job.telemetryAgeMs,
      errorCode: job.errorCode || null,
      message: job.message || '',
    });
  }
  jobs.sort((left, right) => Number(right.running) - Number(left.running)
    || String(right.updatedAt || '').localeCompare(String(left.updatedAt || '')));
  return {
    ok: true,
    generatedAt: new Date(now).toISOString(),
    activeCount: jobs.filter((job) => job.running).length,
    jobs,
  };
}

async function cancelDownload(args, exec, config) {
  const { settings, state, destination } = stateForArgs(args, config);
  if (!state) return stateError('cancel 需要存在的 job_id 或 destination。', 'cancel', 'not_found');
  const jobId = state.jobId || (destination ? jobIdFor(destination) : null);
  if (!jobId) return stateError('cancel 无法定位作业。', 'cancel');
  let view = decorateDownloadState(state);
  if (!view.running) {
    return {
      ...view, ok: true, action: 'cancel', cancel_requested: false,
      message: `worker 已不在运行，无需取消（当前状态：${view.status}）。`,
    };
  }
  const paths = join(settings.stateDir, 'jobs', jobId);
  writeFileSync(join(paths, 'cancel.flag'), 'cancel\n', 'utf8');
  const waitSeconds = integerInRange(args?.wait_seconds, 0, 0, MAX_WAIT_SECONDS);
  let waited = null;
  if (waitSeconds > 0) waited = await waitForState(settings, jobId, waitSeconds, exec?.signal);
  view = waited || decorateDownloadState(readStateByJobId(settings, jobId));
  return {
    ...(view || {}), ok: true, action: 'cancel', jobId, cancel_requested: true,
    message: view?.status === 'cancelled'
      ? '下载已取消；已校验的 Range 分块会保留，下一次 start 可从检查点续传。'
      : '已写入取消请求；后台 worker 会在下一次检查时停止并保留检查点。',
  };
}

export async function executeDownload(args, exec, config = {}) {
  const action = args?.action;
  try {
    if (action === 'start') return await startDownload(args, exec, config);
    if (action === 'status') return await inspectDownload(args, exec, config);
    if (action === 'list') return listDownloads(args, config);
    if (action === 'cancel') return await cancelDownload(args, exec, config);
    return stateError('action 必须是 start、status、cancel 或 list。', String(action || 'status'));
  } catch (error) {
    return stateError(`下载工具内部错误：${error?.message || error}`, String(action || 'status'), 'internal_error');
  }
}

const STATUS_LABELS = {
  starting: '正在启动', probing: '正在探测来源', downloading: '正在下载', verifying: '正在校验',
  completed: '已完成', failed: '失败', cancelled: '已取消', interrupted: '已中断（worker 不在运行）',
};

function progressBar(percent, width = 20) {
  const filled = Math.max(0, Math.min(width, Math.round((percent / 100) * width)));
  return `[${'#'.repeat(filled)}${'-'.repeat(width - filled)}]`;
}

function renderJob(view) {
  const lines = [];
  const status = view.status || 'unknown';
  lines.push(`自动续传与加速下载 · ${STATUS_LABELS[status] || status}${view.running ? ' · 后台运行中' : ''}`);
  if (view.percent !== null && view.percent !== undefined && status !== 'completed') {
    lines.push(`进度：${progressBar(view.percent)} ${view.percent}% · ${formatBytes(view.receivedBytes)} / ${formatBytes(view.totalBytes)}`);
  } else if (status === 'completed') {
    lines.push(`大小：${formatBytes(view.totalBytes)}`);
  } else if (Number.isFinite(view.receivedBytes)) {
    lines.push(`已接收：${formatBytes(view.receivedBytes)} / ${formatBytes(view.totalBytes)}`);
  }
  if (status === 'downloading' && view.running) {
    if (view.mode === 'ranged') {
      lines.push(`正在写入：${view.activeChunks || 0} 个分块在途 · ${view.effectiveWorkers || 0} 个 worker 已启用`);
    }
    const liveSpeed = Number.isFinite(view.speedBytesPerSecond) && view.speedBytesPerSecond > 0
      ? `${formatBytes(view.speedBytesPerSecond)}/s`
      : '等待新数据';
    const eta = Number.isFinite(view.etaSeconds)
      ? ` · 预计剩余 ${formatDuration(view.etaSeconds)}`
      : '';
    lines.push(`实时：${view.stalled ? '已超过 3 秒没有新数据' : liveSpeed + eta}`);
    if (view.retryCount > 0) lines.push(`本次自动重试：${view.retryCount} 次`);
  }
  if (view.mode === 'ranged') {
    lines.push(`方式：HTTP Range 并发 · ${view.workers || '—'} 路配置 · 分块 ${formatBytes(view.chunkBytes)} · ${view.chunksDone || 0}/${view.chunksTotal || 0} 块`);
    lines.push(`续传：${view.resumable ? '支持（按块检查点 + 源校验器）' : '不支持（来源未提供强 ETag / Last-Modified；本次并发可用，重启从头）'}`);
  } else if (view.mode === 'single') {
    lines.push('方式：单连接 GET · 来源不支持 Range 或总长未知 · 不可跨次续传');
  }
  if (view.resumedBytes > 0) lines.push(`本次跳过已完成数据：${formatBytes(view.resumedBytes)}`);
  if (view.averageBytesPerSecond > 0) lines.push(`本次平均速度：${formatBytes(view.averageBytesPerSecond)}/s`);
  if (view.jobId) lines.push(`作业 ID：${view.jobId}`);
  if (view.destination) lines.push(`目标：${view.destination}`);
  if (view.url) lines.push(`来源：${view.url}`);
  if (view.message) lines.push(`状态：${view.message}`);
  if (view.error) lines.push(`错误：${truncate(view.error, 500)}`);
  if (view.status === 'running' || view.running) {
    lines.push('下一步：用 action="status" 与 job_id 查询；wait_seconds 最多等待 60 秒，超时不会取消后台任务。');
  } else if (view.status === 'completed') {
    lines.push('下一步：文件已落位，可直接使用。');
  } else if (view.errorCode === 'integrity_mismatch') {
    lines.push('下一步：校验失败，未覆盖目标文件；再次 action="start" 会丢弃旧的坏分块并从头下载。');
  } else if (view.status === 'cancelled' || view.status === 'interrupted' || view.status === 'failed') {
    lines.push(view.resumable
      ? '下一步：再次 action="start" 并给出相同 url/destination，将从已校验检查点续传。'
      : '下一步：来源不可安全续传；再次 action="start" 会从头开始。');
  }
  return lines.join('\n');
}

export function renderDownloadResult(value) {
  if (value?.action === 'list') {
    const lines = [`自动续传与加速下载 · 最近作业（${value.count || 0} 个）`];
    if (!value.jobs?.length) lines.push('暂无下载作业。');
    for (const [index, job] of (value.jobs || []).entries()) {
      lines.push(`${index + 1}. ${STATUS_LABELS[job.status] || job.status} · ${formatBytes(job.completedBytes)} / ${formatBytes(job.totalBytes)} · ${job.jobId || '—'} · ${job.destination || '—'}`);
    }
    if (value.stateDir) lines.push(`状态目录：${value.stateDir}`);
    return lines.join('\n');
  }
  if (value?.ok === false) {
    return [`自动续传与加速下载 · 请求未执行`, `状态：${value.status || 'error'}`, `说明：${value.message || ''}`].join('\n');
  }
  return renderJob(value || {});
}

export function createDownloadTool(getConfig) {
  return {
    name: DOWNLOAD_TOOL_NAME,
    description: [
      '通用下载执行器：在 DSH 任务中需要从 HTTP(S) 下载文件时优先使用它，而不是 curl/wget/Invoke-WebRequest/requests。',
      '服务端支持 Accept-Ranges/206 时自动并发分段（默认 8 路、4 MiB/块），每块落盘并 fsync 后写检查点；相同 url/destination 再次 start 可跳过已完成块。',
      '来源不支持 Range 或总长未知时自动降级为单连接 GET，此时无法跨次续传。可选 SHA-256 通过后才提升到目标路径；默认不覆盖已有目标。',
      'start 在后台运行并立即返回 job_id；用 status 查看，参数 wait_seconds 可短暂等待（最多 60 秒，不取消任务）。cancel 保留已完成 Range 块以便续传；list 查看最近作业。',
      'headers 可传 Authorization 等认证请求头，但不会写入状态或日志；不要把 Cookie/Token 写进回复。仅 http/https，不处理 TLS 中间人、不绕过站点授权。',
    ].join('\n'),
    parameters: {
      type: 'object',
      properties: {
        action: {
          type: 'string',
          enum: ['start', 'status', 'cancel', 'list'],
          description: 'start=启动或续传；status=查询一个作业（job_id 或 destination）；cancel=请求停止并保留 Range 检查点；list=查看最近作业。',
        },
        url: { type: 'string', description: 'start 必填：完整的 http:// 或 https:// 下载 URL。' },
        destination: { type: 'string', description: '最终输出文件路径；推荐绝对路径。start 必填；status/cancel 可用它定位作业。' },
        job_id: { type: 'string', description: 'start 返回的作业 ID；status/cancel 用它定位。' },
        wait_seconds: { type: 'integer', description: '可选：start/status/cancel 最多等待多少秒（0–60），超时不取消后台任务。' },
        overwrite: { type: 'boolean', description: 'start 可选：为 true 时允许替换已存在的目标文件（失败会保留旧文件）。默认 false。' },
        sha256: { type: 'string', description: 'start 可选：期望的 SHA-256（64 位十六进制）。只有校验匹配才落位到目标路径。' },
        headers: {
          type: 'object',
          additionalProperties: { type: 'string' },
          description: 'start 可选：额外的 HTTP 请求头，如 {"Authorization":"Bearer ..."}。Range/Encoding 等完整性相关头由引擎管理。',
        },
        workers: { type: 'integer', description: 'start 可选：并发 Range 连接数，1–32；默认读取插件配置 downloadWorkers 或 8。' },
        chunk_bytes: { type: 'integer', description: 'start 可选：分块字节数，1024–67108864；默认读取 downloadChunkBytes 或 4 MiB。' },
        max_retries: { type: 'integer', description: 'start 可选：每块失败后的重试次数，0–20；默认 6。' },
        limit: { type: 'integer', description: 'list 可选：最多返回多少条，1–100，默认 20。' },
      },
      required: ['action'],
      additionalProperties: false,
    },
    output: {
      schema: { type: 'object', additionalProperties: true },
      render: (_args, value) => [{ type: 'text', text: renderDownloadResult(value) }],
    },
    timeoutMs: 180000,
    isConcurrencySafe: (args) => args?.action === 'status' || args?.action === 'list',
    presentCall: (args) => ({
      card: 'generic',
      title: `续传与加速下载 · ${args?.action || 'status'}`,
      kind: 'execute',
      rawInput: args?.destination || args?.job_id || '',
    }),
    execute: (args, exec) => executeDownload(args, exec, getConfig()),
  };
}
