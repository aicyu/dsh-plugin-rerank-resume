import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const source = readFileSync(new URL('../client.js', import.meta.url), 'utf8');
const marker = '    return {\n      inject:';
assert.equal(source.split(marker).length, 2, 'client factory keeps one expected return marker');
let descriptor;
vm.runInNewContext(
  source.replace(marker, '    return {\n      __test: { summaryFor, activePercent, formatEta, formatBytes, detailRowsFor, detailProgressLabel, detailStatusLabel, detailStyleFor, hasVisibleDockJobs, LOCALES },\n      inject:'),
  {
    window: { __ModuleLoader__: { load(value) { descriptor = value; } }, innerWidth: 1000, innerHeight: 600 },
    AbortController, setTimeout, clearTimeout,
  },
);
const testApi = descriptor.factory((name) => {
  assert.equal(name, 'react');
  return {
    createElement() {}, useEffect() {}, useState() {},
    useId() { return ':rr:'; }, useRef(initial) { return { current: initial }; },
  };
}).__test;

function translate(language) {
  return (key, parameters = {}) => testApi.LOCALES[language][key]
    .replace(/\{(\w+)\}/g, (_, name) => String(parameters[name]));
}

const zh = translate('zh');
const job = (overrides = {}) => ({
  jobId: 'a'.repeat(32), name: 'model.bin', status: 'downloading', running: true,
  percent: null, totalBytes: null, receivedBytes: 1024, speedBytesPerSecond: 5_242_880,
  etaSeconds: 20, stalled: false, ...overrides,
});

test('client locale dictionary keeps both baseline languages and complete placeholders', () => {
  assert.deepEqual(Object.keys(testApi.LOCALES), ['zh', 'en']);
  assert.deepEqual(Object.keys(testApi.LOCALES.zh).sort(), Object.keys(testApi.LOCALES.en).sort());
  for (const dictionary of Object.values(testApi.LOCALES)) {
    for (const value of Object.values(dictionary)) assert.equal(typeof value, 'string');
  }
});

test('unknown-length downloads show live speed without claiming the transfer is stalled', () => {
  const summary = testApi.summaryFor([job()], [job()], zh);
  assert.equal(testApi.activePercent(job()), null);
  assert.equal(summary.text, 'model.bin');
  assert.equal(summary.announcement, '');
  assert.match(summary.metric, /\/s$/);
  assert.equal(summary.full.includes('等待新数据'), false);
});

test('checksum verification is indeterminate and never rendered as a measured percentage', () => {
  const verifying = job({ status: 'verifying', percent: 100, speedBytesPerSecond: 0, etaSeconds: null });
  const summary = testApi.summaryFor([verifying], [verifying], zh);
  assert.equal(testApi.activePercent(verifying), null);
  assert.equal(summary.percent, null);
  assert.equal(summary.text, '正在校验文件');
  assert.equal(summary.full, '正在校验文件');
  assert.equal(/\d+%/.test(summary.full), false);
});

test('a genuinely stalled transfer is visible, announced, and does not show stale speed or ETA', () => {
  const stalled = job({ percent: 25, totalBytes: 4096, stalled: true, etaSeconds: 10 });
  const summary = testApi.summaryFor([stalled], [stalled], zh);
  assert.equal(summary.text, 'model.bin · 等待新数据');
  assert.equal(summary.announcement, '等待新数据');
  assert.equal(summary.metric, '');
  assert.equal(summary.full.includes('/s'), false);
  assert.equal(summary.full.includes('预计剩余'), false);
});

test('terminal failures keep their error code and missing verified files never display success', () => {
  const missing = job({
    status: 'failed', running: false, errorCode: 'destination_missing', percent: null,
    speedBytesPerSecond: 0, etaSeconds: null,
  });
  const summary = testApi.summaryFor([missing], [], zh);
  assert.equal(summary.text, '下载未完成 model.bin');
  assert.equal(summary.percent, null);
  assert.match(summary.full, /destination_missing$/);
  assert.equal(summary.announcement, summary.full);
});

const rows = (overrides = {}, t = zh) => Object.fromEntries(
  testApi.detailRowsFor(job(overrides), t).map((row) => [row.label, row.value]),
);

test('details expose measured progress, transfer mode and safe recovery telemetry', () => {
  const detail = rows({
    percent: 33.33, totalBytes: 10_485_760, receivedBytes: 3_333_333,
    mode: 'ranged', chunksTotal: 3, chunksDone: 1, effectiveWorkers: 4,
    retryCount: 2, resumedBytes: 1024, etaSeconds: 5,
  });
  assert.equal(detail['状态'], '下载中');
  assert.equal(detail['进度'], '33.3%');
  assert.equal(detail['总大小'], '10.00 MB');
  assert.equal(detail['实时速度'], '5.00 MB/s');
  assert.equal(detail['预计剩余'], '5 秒');
  assert.equal(detail['传输方式'], '分段并行');
  assert.equal(detail['已完成分块'], '1 / 3');
  assert.equal(detail['并发连接'], '4');
  assert.equal(detail['重试次数'], '2');
  assert.equal(detail['已复用数据'], '1.0 KB');
});

test('stalled details keep waiting visible and hide stale speed and ETA', () => {
  const detail = rows({ percent: 25, totalBytes: 4096, stalled: true, etaSeconds: 10 });
  assert.equal(detail['进度'], '25%');
  assert.equal(detail['实时速度'], '等待新数据');
  assert.equal(detail['预计剩余'], undefined);
  assert.equal(Object.values(detail).some((value) => value.includes('/s')), false);
});

test('verification details are explicitly indeterminate, including a 100 percent byte counter', () => {
  const detail = rows({
    status: 'verifying', running: false, percent: 100, speedBytesPerSecond: 0,
    etaSeconds: null, mode: 'ranged', chunksTotal: 3, chunksDone: 3, effectiveWorkers: 0,
  });
  assert.equal(detail['状态'], '校验中');
  assert.equal(detail['进度'], '不确定（校验中）');
  assert.equal(detail['实时速度'], undefined);
  assert.equal(detail['并发连接'], undefined);
});

test('terminal details retain failure code within a viewport-bounded panel position', () => {
  const detail = rows({
    status: 'failed', running: false, errorCode: 'destination_missing', percent: null,
    speedBytesPerSecond: 0, etaSeconds: null,
  });
  assert.equal(detail['状态'], '未完成');
  assert.equal(detail['进度'], '未知');
  assert.equal(detail['错误码'], 'destination_missing');
  const style = testApi.detailStyleFor({ getBoundingClientRect() { return { right: 900, top: 580 }; } });
  assert.deepEqual({ ...style }, { left: '540px', bottom: '28px', width: '360px', maxHeight: '420px' });
  assert.equal(testApi.hasVisibleDockJobs({ jobs: [] }), false);
  assert.equal(testApi.hasVisibleDockJobs({ jobs: [{ running: true }] }), true);
});

test('details opt into the browser top layer so sidebars cannot cover values or close control', () => {
  const component = source.slice(source.indexOf('function DownloadDock'), source.indexOf('    return {\n      inject:'));
  assert.match(component, /popover: 'manual'/);
  assert.match(component, /typeof panel\.showPopover === 'function'/);
  assert.match(component, /panel\.showPopover\(\)/);
  assert.match(component, /panel\.hidePopover\(\)/);
  assert.match(source, /margin: 0; inset: auto;/);
  assert.match(source, /\.dsh-rr-detail-close:focus-visible/);
});
