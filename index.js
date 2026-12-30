/**
 * Host-only DSH plugin: expose the bge-reranker-base resume/accelerate task as
 * the `rerank_resume` agent tool.
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  closeSync,
  createReadStream,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { homedir } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  createDownloadTool,
  DOWNLOAD_POLICY,
  DOWNLOAD_POLICY_SECTION,
  DOWNLOAD_PROGRESS_ROUTE,
  readDownloadProgress,
} from './download_host.mjs';

export const name = 'rerank-resume';
export const inject = ['tools', 'systemPrompt'];

const MODEL = 'BAAI/bge-reranker-base';
const FILE = 'model.safetensors';
const WORKER_PATH = fileURLToPath(new URL('./resume_worker.py', import.meta.url));
const DEFAULT_URL =
  'https://hf-mirror.com/BAAI/bge-reranker-base/resolve/main/model.safetensors';
const DEFAULT_EXPECTED_SIZE = 1112206140;
const DEFAULT_EXPECTED_SHA =
  'ced967c45fd1902eb92716c9ceeca7c95a936770ea9db611f5a841b926e33fbd';
const DEFAULT_REPO =
  'D:\\kb-rag-data\\models\\huggingface\\hub\\models--BAAI--bge-reranker-base';
const DEFAULT_INCOMPLETE_SUFFIX = '.db17a80e.incomplete';
const ACTIVE_STATUSES = new Set(['starting', 'downloading', 'verifying', 'promoting']);
const MAX_WAIT_SECONDS = 60;

let launching = false;

function sleep(ms) {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, ms));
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
  writeFileSync(temp, `${JSON.stringify(value, null, 2)}\n`, 'utf8');
  try {
    renameSync(temp, path);
  } catch (error) {
    // Windows can briefly refuse a rename over a file another reader has open.
    try {
      rmSync(path, { force: true });
      renameSync(temp, path);
    } catch {
      throw error;
    }
  }
}

function safeStat(path) {
  try {
    return statSync(path);
  } catch {
    return null;
  }
}

function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error && error.code === 'EPERM';
  }
}

function normalizePositiveInteger(value, fallback, max = Number.MAX_SAFE_INTEGER) {
  const number = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
  if (!Number.isSafeInteger(number) || number <= 0 || number > max) return fallback;
  return number;
}

/**
 * Build effective settings from the plugin row's config. Tests use the same
 * builder with a temporary repo, tiny fixture, and localhost URL.
 */
export function buildSettings(config = {}) {
  const env = process.env;
  const repoDir = String(
    config.repoDir || env.RERANK_HF_REPO || DEFAULT_REPO,
  );
  const dshHome = env.DSH_HOME || join(homedir(), '.dsh');
  const stateDir = String(
    config.stateDir ||
      env.RERANK_RESUME_STATE_DIR ||
      join(dshHome, 'rerank-resume'),
  );
  const expectedSha256 = String(
    config.expectedSha256 || DEFAULT_EXPECTED_SHA,
  ).toLowerCase();
  const expectedSize = normalizePositiveInteger(
    config.expectedSize,
    DEFAULT_EXPECTED_SIZE,
  );
  const workers = normalizePositiveInteger(config.workers, 12, 64);
  const chunkBytes = normalizePositiveInteger(
    config.chunkBytes,
    4 * 1024 * 1024,
    64 * 1024 * 1024,
  );
  const maxRetries = normalizePositiveInteger(config.maxRetries, 6, 20);
  const incompletePath = config.incompletePath
    ? String(config.incompletePath)
    : join(repoDir, 'blobs', expectedSha256 + DEFAULT_INCOMPLETE_SUFFIX);
  return {
    repoDir,
    stateDir,
    expectedSha256,
    expectedSize,
    workers,
    chunkBytes,
    maxRetries,
    url: String(config.url || DEFAULT_URL),
    incompletePath,
    pythonPath: config.pythonPath ? String(config.pythonPath) : '',
    blobPath: join(repoDir, 'blobs', expectedSha256),
    snapshotRoot: join(repoDir, 'snapshots'),
    stateFile: join(stateDir, 'state.json'),
    verificationFile: join(stateDir, 'verification.json'),
    logPath: join(stateDir, 'worker.log'),
    workerPath: WORKER_PATH,
  };
}

function firstSnapshotDir(snapshotRoot) {
  try {
    const dirs = readdirSync(snapshotRoot, { withFileTypes: true })
      .filter((entry) => entry.isDirectory())
      .map((entry) => entry.name)
      .sort();
    return dirs.length > 0 ? join(snapshotRoot, dirs[0]) : null;
  } catch {
    return null;
  }
}

/**
 * Inspect real cache artifacts and worker/verification state without touching
 * the network. Exported so tests can cover the state matrix.
 */
export function inspectStatus(settings) {
  const state = readJson(settings.stateFile);
  const verification = readJson(settings.verificationFile);
  const blobStat = safeStat(settings.blobPath);
  const incompleteStat = safeStat(settings.incompletePath);
  const snapshotDir = firstSnapshotDir(settings.snapshotRoot);
  const snapshotPath = snapshotDir ? join(snapshotDir, FILE) : null;
  const snapshotStat = snapshotPath ? safeStat(snapshotPath) : null;
  const workerActive =
    state !== null &&
    ACTIVE_STATUSES.has(state.status) &&
    pidAlive(state.pid);
  const artifactsComplete =
    blobStat !== null &&
    blobStat.isFile() &&
    blobStat.size === settings.expectedSize &&
    snapshotStat !== null &&
    snapshotStat.isFile() &&
    snapshotStat.size === settings.expectedSize;

  let verified = null;
  let verificationStatus = 'unverified';
  let verificationSha = null;
  let verifiedAt = null;

  if (artifactsComplete) {
    if (
      verification !== null &&
      verification.size === blobStat.size &&
      verification.mtimeMs === blobStat.mtimeMs &&
      verification.expectedSha256 === settings.expectedSha256
    ) {
      verified = verification.matches === true;
      verificationStatus = verified ? 'matched' : 'mismatch';
      verificationSha = verification.sha256 || null;
      verifiedAt = verification.verifiedAt || null;
    } else if (
      state !== null &&
      state.status === 'completed' &&
      state.sha256_ok === true &&
      state.expected_sha256 === settings.expectedSha256 &&
      typeof state.final_mtime_ms === 'number' &&
      Math.abs(state.final_mtime_ms - blobStat.mtimeMs) < 2
    ) {
      verified = true;
      verificationStatus = 'matched';
      verificationSha = state.sha256 || null;
      verifiedAt = state.finished_at || null;
    }
  }

  let phase;
  if (workerActive) {
    phase = state.status === 'starting' ? 'starting' : 'running';
  } else if (artifactsComplete) {
    phase = verificationStatus === 'mismatch' ? 'checksum_mismatch' : 'complete';
  } else if (blobStat !== null && blobStat.size !== settings.expectedSize) {
    phase = 'invalid_final';
  } else if (
    blobStat !== null &&
    blobStat.size === settings.expectedSize &&
    (snapshotStat === null || snapshotStat.size !== settings.expectedSize)
  ) {
    phase = 'needs_snapshot';
  } else if (incompleteStat !== null && incompleteStat.size > settings.expectedSize) {
    phase = 'invalid_incomplete';
  } else if (
    state !== null &&
    state.status === 'failed' &&
    blobStat === null &&
    incompleteStat !== null
  ) {
    phase = String(state.error || '').includes('sha256_mismatch')
      ? 'checksum_mismatch'
      : 'failed';
  } else if (incompleteStat !== null) {
    phase =
      incompleteStat.size === settings.expectedSize
        ? 'ready_to_verify'
        : 'resumable';
  } else {
    phase = 'missing';
  }

  let progress = null;
  if (workerActive && state !== null) {
    const done = Number(state.done_bytes) || 0;
    progress = {
      doneBytes: done,
      totalBytes: settings.expectedSize,
      percent: Math.max(
        0,
        Math.min(100, Math.round((done / settings.expectedSize) * 1000) / 10),
      ),
      chunksDone: Number(state.chunks_done) || 0,
      chunksTotal: Number(state.chunks_total) || 0,
      mbPerSecond: Number(state.bytes_per_s) || 0,
      elapsedSeconds: Number(state.elapsed_s) || 0,
    };
  } else if (
    (phase === 'resumable' || phase === 'ready_to_verify') &&
    incompleteStat !== null
  ) {
    progress = {
      doneBytes: incompleteStat.size,
      totalBytes: settings.expectedSize,
      percent:
        Math.round((incompleteStat.size / settings.expectedSize) * 1000) / 10,
      chunksDone: null,
      chunksTotal: null,
      mbPerSecond: null,
      elapsedSeconds: null,
    };
  } else if (artifactsComplete) {
    progress = {
      doneBytes: settings.expectedSize,
      totalBytes: settings.expectedSize,
      percent: 100,
      chunksDone: null,
      chunksTotal: null,
      mbPerSecond: null,
      elapsedSeconds: null,
    };
  }

  let worker = null;
  if (state !== null && typeof state === 'object') {
    worker = {
      pid: Number.isInteger(state.pid) ? state.pid : null,
      status: state.status || 'unknown',
      startedAt: state.started_at || null,
      updatedAt: state.updated_at || null,
      finishedAt: state.finished_at || null,
      error: state.error || null,
      logPath: settings.logPath,
    };
  }

  let guidance;
  switch (phase) {
    case 'complete':
      guidance =
        verificationStatus === 'matched'
          ? '无需操作：权重已就位且 SHA-256 已通过校验。'
          : '权重文件已就位；如需确认内容完整性，调用 action="verify"。';
      break;
    case 'resumable':
    case 'ready_to_verify':
    case 'needs_snapshot':
      guidance = '调用 action="start" 继续当前模型的下载、校验与快照落位。';
      break;
    case 'running':
    case 'starting':
      guidance =
        '后台任务正在运行；稍后调用 action="status" 查看，等待不会取消任务。';
      break;
    case 'checksum_mismatch':
      guidance =
        '校验失败，文件没有被提升为正式权重；请保留现场并检查下载源或缓存。';
      break;
    case 'missing':
      guidance =
        '未找到该模型的 incomplete 文件；本工具只续传已有前缀，不会从零创建下载。';
      break;
    case 'invalid_final':
    case 'invalid_incomplete':
      guidance = '文件大小异常，本工具不会覆盖或继续写入；请先人工检查缓存。';
      break;
    default:
      guidance = state && state.error ? `上次任务失败：${state.error}` : '';
  }

  return {
    ok: !['invalid_final', 'invalid_incomplete', 'missing'].includes(phase),
    model: MODEL,
    file: FILE,
    phase,
    running: workerActive,
    verified,
    verification: {
      status: verificationStatus,
      sha256: verificationSha,
      verifiedAt,
    },
    progress,
    expected: { size: settings.expectedSize, sha256: settings.expectedSha256 },
    blob: {
      path: settings.blobPath,
      exists: blobStat !== null,
      size: blobStat ? blobStat.size : null,
    },
    snapshot: {
      path: snapshotPath,
      exists: snapshotStat !== null,
      size: snapshotStat ? snapshotStat.size : null,
    },
    incomplete: {
      path: settings.incompletePath,
      exists: incompleteStat !== null,
      size: incompleteStat ? incompleteStat.size : null,
    },
    worker,
    guidance,
  };
}

function resolvePython(settings) {
  const env = process.env;
  const configured = settings.pythonPath || env.RERANK_PYTHON || env.KB_PYTHON;
  if (configured) return configured;
  const dshHome = env.DSH_HOME || join(homedir(), '.dsh');
  try {
    const first = readFileSync(join(dshHome, 'kb-rag', 'python.txt'), 'utf8')
      .split(/\r?\n/)[0]
      .trim();
    if (first) return first;
  } catch {
    // Fall through to the venv and PATH candidates.
  }
  const candidates = [
    join(dshHome, 'kb-rag', 'venv', 'Scripts', 'python.exe'),
    join(dshHome, 'kb-rag', 'venv', 'bin', 'python'),
    'C:\\Python314\\python.exe',
    'C:\\Python313\\python.exe',
    'C:\\Python312\\python.exe',
  ];
  for (const candidate of candidates) {
    if (!isAbsolute(candidate) || existsSync(candidate)) return candidate;
  }
  return 'python';
}

function appendLogHint(settings) {
  try {
    const text = readFileSync(settings.logPath, 'utf8');
    const lines = text.trimEnd().split(/\r?\n/);
    return lines.slice(-8).join('\n').slice(-2000);
  } catch {
    return '';
  }
}

async function spawnWorker(settings, childEnv) {
  mkdirSync(settings.stateDir, { recursive: true });
  const logFd = openSync(settings.logPath, 'a');
  const workerArgs = [
    settings.workerPath,
    '--repo-dir',
    settings.repoDir,
    '--url',
    settings.url,
    '--expected-size',
    String(settings.expectedSize),
    '--expected-sha256',
    settings.expectedSha256,
    '--incomplete',
    settings.incompletePath,
    '--state-file',
    settings.stateFile,
    '--workers',
    String(settings.workers),
    '--chunk-bytes',
    String(settings.chunkBytes),
    '--max-retries',
    String(settings.maxRetries),
  ];
  try {
    const child = await new Promise((resolvePromise, rejectPromise) => {
      const processHandle = spawn(resolvePython(settings), workerArgs, {
        cwd: settings.stateDir,
        detached: true,
        windowsHide: true,
        stdio: ['ignore', logFd, logFd],
        env: childEnv,
      });
      processHandle.once('spawn', () => resolvePromise(processHandle));
      processHandle.once('error', rejectPromise);
    });
    child.unref();
    return child;
  } finally {
    closeSync(logFd);
  }
}

async function startWorker(settings) {
  const before = inspectStatus(settings);
  if (before.running) {
    return {
      ...before,
      action: 'start',
      message: '后台任务已在运行，本次未重复启动 worker。',
    };
  }
  if (before.phase === 'complete') {
    return {
      ...before,
      action: 'start',
      message: '权重与快照已经完整就位，本次未重复下载。',
    };
  }
  if (!['resumable', 'ready_to_verify', 'needs_snapshot', 'failed', 'checksum_mismatch'].includes(before.phase)) {
    return {
      ...before,
      ok: false,
      action: 'start',
      message: `当前状态为 ${before.phase}，无法启动续传；未修改任何文件。`,
    };
  }
  if (launching) {
    return {
      ...before,
      action: 'start',
      message: '另一个 start 调用正在启动 worker，本次未重复启动。',
    };
  }
  launching = true;
  try {
    const previousUpdatedAt = readJson(settings.stateFile)?.updated_at || null;
    const previousPid = readJson(settings.stateFile)?.pid || null;
    let child;
    try {
      child = await spawnWorker(settings, { ...process.env, PYTHONUNBUFFERED: '1' });
    } catch (error) {
      return {
        ...inspectStatus(settings),
        ok: false,
        action: 'start',
        message: `无法启动 Python worker：${error?.message || String(error)}`,
      };
    }
    let latest = inspectStatus(settings);
    for (let attempt = 0; attempt < 30; attempt += 1) {
      await sleep(100);
      latest = inspectStatus(settings);
      const state = readJson(settings.stateFile);
      const changed =
        state !== null &&
        (state.updated_at !== previousUpdatedAt || state.pid !== previousPid);
      if (
        changed &&
        (latest.running ||
          latest.phase === 'complete' ||
          latest.phase === 'checksum_mismatch' ||
          latest.worker?.status === 'failed')
      ) {
        break;
      }
    }
    const workerStarted =
      latest.running ||
      latest.phase === 'complete' ||
      latest.phase === 'checksum_mismatch' ||
      latest.worker?.status === 'failed';
    if (!workerStarted) {
      const tail = appendLogHint(settings);
      return {
        ...latest,
        ok: false,
        action: 'start',
        message: `Python worker 已派生（PID ${child.pid}），但未观察到它的状态；请查看日志。${tail ? `\n${tail}` : ''}`,
      };
    }
    return {
      ...latest,
      action: 'start',
      message: latest.running
        ? `已启动后台续传 worker（PID ${latest.worker.pid}）。`
        : latest.phase === 'complete'
          ? '后台 worker 已完成校验与快照落位。'
          : '后台 worker 已启动但报告了失败，请查看错误和日志。',
    };
  } finally {
    launching = false;
  }
}

function hashFile(path, signal) {
  return new Promise((resolvePromise, rejectPromise) => {
    const hash = createHash('sha256');
    const stream = createReadStream(path);
    const onAbort = () => stream.destroy(new Error('校验已取消'));
    if (signal) {
      if (signal.aborted) {
        onAbort();
      } else {
        signal.addEventListener('abort', onAbort, { once: true });
      }
    }
    stream.on('data', (chunk) => hash.update(chunk));
    stream.on('error', (error) => {
      if (signal) signal.removeEventListener('abort', onAbort);
      rejectPromise(error);
    });
    stream.on('end', () => {
      if (signal) signal.removeEventListener('abort', onAbort);
      resolvePromise(hash.digest('hex'));
    });
  });
}

async function verifyFinal(settings, signal) {
  const stat = safeStat(settings.blobPath);
  if (!stat || !stat.isFile()) {
    return {
      ok: false,
      reason: 'final_missing',
      message: '正式权重尚不存在，无法做最终 SHA-256 校验。',
    };
  }
  if (stat.size !== settings.expectedSize) {
    return {
      ok: false,
      reason: 'size_mismatch',
      message: `正式权重大小为 ${stat.size}，预期 ${settings.expectedSize}。`,
    };
  }
  const digest = await hashFile(settings.blobPath, signal);
  const matches = digest === settings.expectedSha256;
  writeJsonAtomic(settings.verificationFile, {
    model: MODEL,
    file: FILE,
    path: settings.blobPath,
    size: stat.size,
    mtimeMs: stat.mtimeMs,
    expectedSha256: settings.expectedSha256,
    sha256: digest,
    matches,
    verifiedAt: new Date().toISOString(),
  });
  return {
    ok: matches,
    reason: matches ? 'matched' : 'checksum_mismatch',
    message: matches
      ? 'SHA-256 校验通过。'
      : 'SHA-256 与预期不一致；未修改或提升任何权重文件。',
  };
}

async function waitForWorker(settings, seconds, signal) {
  let status = inspectStatus(settings);
  const waitUntil = Date.now() + seconds * 1000;
  while (status.running && Date.now() < waitUntil) {
    if (signal?.aborted) {
      throw new Error('等待已取消；后台下载任务不受影响。');
    }
    await sleep(Math.min(400, Math.max(1, waitUntil - Date.now())));
    status = inspectStatus(settings);
  }
  return status;
}

export function formatBytes(bytes) {
  if (!Number.isFinite(bytes)) return '未知';
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(2)} GiB`;
  if (bytes >= 1024 ** 2) return `${(bytes / 1024 ** 2).toFixed(1)} MiB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${bytes} B`;
}

const PHASE_LABELS = {
  complete: '已完成',
  running: '后台运行中',
  starting: '正在启动',
  resumable: '可续传',
  ready_to_verify: '待最终校验',
  needs_snapshot: '待补齐快照',
  missing: '缺少 incomplete 文件',
  failed: '上次任务失败',
  checksum_mismatch: 'SHA-256 不匹配',
  invalid_final: '正式权重大小异常',
  invalid_incomplete: 'incomplete 文件大小异常',
};

export function renderResult(value) {
  const lines = [`重排模型续传 · ${PHASE_LABELS[value.phase] || value.phase}`];
  if (value.message) lines.push(value.message);
  if (value.progress) {
    const p = value.progress;
    let progressLine = `进度：${formatBytes(p.doneBytes)} / ${formatBytes(p.totalBytes)}（${p.percent}%）`;
    if (p.chunksTotal !== null && p.chunksTotal !== undefined) {
      progressLine += ` · 分块 ${p.chunksDone ?? '?'} / ${p.chunksTotal}`;
    }
    if (p.mbPerSecond !== null && p.mbPerSecond !== undefined) {
      progressLine += ` · ${p.mbPerSecond.toFixed(2)} MiB/s`;
    }
    if (p.elapsedSeconds !== null && p.elapsedSeconds !== undefined) {
      progressLine += ` · 已运行 ${p.elapsedSeconds.toFixed(0)} 秒`;
    }
    lines.push(progressLine);
  }
  if (value.verification?.status === 'matched') {
    lines.push(
      `SHA-256：已校验通过${value.verification.sha256 ? `（${value.verification.sha256}）` : ''}`,
    );
  } else if (value.verification?.status === 'mismatch') {
    lines.push(
      `SHA-256：不匹配${value.verification.sha256 ? `（实际 ${value.verification.sha256}）` : ''}`,
    );
  } else if (value.phase === 'complete') {
    lines.push('SHA-256：文件已就位，但本次尚未校验；可调用 action="verify"。');
  }
  if (value.running && value.worker?.pid) {
    lines.push(`后台 PID：${value.worker.pid} · 日志：${value.worker.logPath}`);
  }
  if (value.worker?.error) {
    lines.push(`错误：${value.worker.error}`);
  }
  if (value.guidance) lines.push(value.guidance);
  return lines.join('\n');
}

const TOOL = {
  name: 'rerank_resume',
  description:
    '检查或续传本地 kb-rag 的 BAAI/bge-reranker-base 精排模型权重（仅 model.safetensors，写入既有 Hugging Face 缓存）。' +
    '当精排模型未就绪、下载中断，或需要确认该模型完整性时使用。' +
    'action="status" 只读检查缓存与后台进度；action="start" 在后台启动 12 连接 HTTP Range 续传 worker，立即返回，不阻塞当前任务；' +
    'action="verify" 对已落位的完整权重重新计算 SHA-256（约需数秒）。' +
    'start 在权重已完整就位时不会重复下载；只有 SHA-256 完全匹配才会提升 blob 并写入快照。' +
    '本工具只处理这一个模型和这个缓存，不下载其他模型，也不会凭空创建缺失的 incomplete 前缀。',
  parameters: {
    type: 'object',
    additionalProperties: false,
    required: ['action'],
    properties: {
      action: {
        type: 'string',
        enum: ['status', 'start', 'verify'],
        description:
          'status=只读查看状态；start=按需在后台续传/校验并返回；verify=对已落位的正式权重立即重算 SHA-256。',
      },
      wait_seconds: {
        type: 'integer',
        description:
          'status/start 调用最多等待后台任务多少秒（默认 0，最大 60）。等待超时不会取消后台 worker。verify 忽略此参数。',
      },
    },
  },
  output: {
    schema: { type: 'object', additionalProperties: true },
    render: (_args, value) => [{ type: 'text', text: renderResult(value) }],
  },
  timeoutMs: 180000,
  isConcurrencySafe: (args) => args?.action !== 'start',
  presentCall: (args) => ({
    card: 'generic',
    title: `重排模型续传 · ${args?.action || 'status'}`,
    kind: 'execute',
    rawInput: args?.action || '',
  }),
  async execute(args, exec) {
    const action = args?.action;
    const waitSeconds = Math.max(
      0,
      Math.min(MAX_WAIT_SECONDS, Number.isInteger(args?.wait_seconds) ? args.wait_seconds : 0),
    );
    const settings = buildSettings(configRef);
    let value;
    if (action === 'start') {
      value = await startWorker(settings);
    } else if (action === 'verify') {
      const verification = await verifyFinal(settings, exec?.signal);
      value = {
        ...inspectStatus(settings),
        action: 'verify',
        message: verification.message,
        guidance: verification.ok
          ? '无需操作：正式权重 SHA-256 校验通过。'
          : '校验未通过；请保留现场并检查缓存或下载源。',
      };
      if (!verification.ok) value.ok = false;
      value.verificationResult = verification.reason;
      return value;
    } else {
      value = { ...inspectStatus(settings), action: 'status' };
    }
    if (waitSeconds > 0 && (value.running || action === 'start')) {
      value = { ...(await waitForWorker(settings, waitSeconds, exec?.signal)), action };
    }
    return value;
  },
};

let configRef = {};

function registerDownloadProgressRoute(ctx) {
  // WebServer is an optional Cordis service. `ctx.inject` supplies a scoped
  // context whose `webServer` getter is authorized; reading `ctx.webServer`
  // directly from the plugin's root context raises "cannot get property
  // webServer without inject" and prevents the plugin from activating.
  ctx.inject(['webServer'], (webCtx) => {
    webCtx.effect(
      () => webCtx.webServer.register({
        kind: 'exact',
        path: DOWNLOAD_PROGRESS_ROUTE,
        // Same-origin browser requests are authenticated by the Harness
        // connection. Never expose filenames or progress anonymously.
        auth: 'required',
        handler(request, response) {
          if (request.method !== 'GET' && request.method !== 'HEAD') {
            response.writeHead(405, { Allow: 'GET, HEAD', 'Content-Type': 'application/json; charset=utf-8' });
            response.end('{"ok":false,"error":"method_not_allowed"}');
            return;
          }
          let body;
          try {
            body = JSON.stringify(readDownloadProgress(configRef));
          } catch {
            response.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
            response.end('{"ok":false,"error":"progress_unavailable"}');
            return;
          }
          response.writeHead(200, {
            'Content-Type': 'application/json; charset=utf-8',
            'Content-Length': Buffer.byteLength(body),
            'Cache-Control': 'no-store',
            'X-Content-Type-Options': 'nosniff',
          });
          response.end(request.method === 'HEAD' ? undefined : body);
        },
      }),
      'rerank-resume: register authenticated download progress route',
    );
  });
}

export function apply(ctx, config = {}) {
  configRef = config && typeof config === 'object' ? config : {};
  ctx.effect(
    () => ctx.tools.register(TOOL),
    'rerank-resume: register rerank_resume tool',
  );
  ctx.effect(
    () => ctx.tools.register(createDownloadTool(() => configRef)),
    'rerank-resume: register download_accelerated tool',
  );
  registerDownloadProgressRoute(ctx);
  if (ctx.systemPrompt && typeof ctx.systemPrompt.section === 'function') {
    ctx.effect(
      () => ctx.systemPrompt.section({
        name: DOWNLOAD_POLICY_SECTION,
        order: 500,
        interpolate: false,
        text: DOWNLOAD_POLICY,
      }),
      'rerank-resume: register automatic download routing policy',
    );
  }
}
