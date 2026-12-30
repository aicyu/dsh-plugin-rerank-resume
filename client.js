window.__ModuleLoader__.load({
  id: '@aicyu/dsh-plugin-rerank-resume',
  factory(require) {
    const React = require('react');
    const h = React.createElement;
    const { useEffect, useId, useRef, useState } = React;

    const NS = 'rerank-resume';
    const PROGRESS_URL = '/api/dsh-rerank-resume/download-progress';
    const FETCH_TIMEOUT_MS = 5000;
    const RING_RADIUS = 5.5;
    const RING_CIRCUMFERENCE = 2 * Math.PI * RING_RADIUS;

    const LOCALES = {
      zh: {
        'dock.aria': '自动续传下载：{summary}',
        'dock.preparing': '正在准备下载',
        'dock.verifying': '正在校验文件',
        'dock.activeMany': '正在下载 {count} 项',
        'dock.stalled': '等待新数据',
        'dock.completed': '已下载 {name}',
        'dock.failed': '下载未完成 {name}',
        'dock.cancelled': '已取消 {name}',
        'dock.interrupted': '下载中断 {name}',
        'dock.eta': '预计剩余 {eta}',
        'detail.title': '下载详情',
        'detail.close': '关闭下载详情',
        'detail.status': '状态',
        'detail.status.starting': '准备中',
        'detail.status.downloading': '下载中',
        'detail.status.verifying': '校验中',
        'detail.status.completed': '已完成',
        'detail.status.failed': '未完成',
        'detail.status.cancelled': '已取消',
        'detail.status.interrupted': '已中断',
        'detail.status.unknown': '处理中',
        'detail.progress': '进度',
        'detail.indeterminate': '不确定（校验中）',
        'detail.unknown': '未知',
        'detail.downloaded': '已下载',
        'detail.total': '总大小',
        'detail.speed': '实时速度',
        'detail.eta': '预计剩余',
        'detail.waiting': '等待新数据',
        'detail.noSpeed': '暂无',
        'detail.mode': '传输方式',
        'detail.mode.ranged': '分段并行',
        'detail.mode.single': '单连接',
        'detail.mode.probing': '探测中',
        'detail.chunks': '已完成分块',
        'detail.connections': '并发连接',
        'detail.retries': '重试次数',
        'detail.resumed': '已复用数据',
        'detail.errorCode': '错误码',
        'detail.unnamed': '未命名下载',
        'eta.seconds': '{n} 秒',
        'eta.minutes': '{m} 分 {s} 秒',
        'eta.hours': '{h} 小时 {m} 分',
      },
      en: {
        'dock.aria': 'Resumable download: {summary}',
        'dock.preparing': 'Preparing download',
        'dock.verifying': 'Verifying file',
        'dock.activeMany': 'Downloading {count} items',
        'dock.stalled': 'Waiting for new data',
        'dock.completed': 'Downloaded {name}',
        'dock.failed': 'Download incomplete {name}',
        'dock.cancelled': 'Download cancelled {name}',
        'dock.interrupted': 'Download interrupted {name}',
        'dock.eta': '{eta} remaining',
        'detail.title': 'Download details',
        'detail.close': 'Close download details',
        'detail.status': 'Status',
        'detail.status.starting': 'Starting',
        'detail.status.downloading': 'Downloading',
        'detail.status.verifying': 'Verifying',
        'detail.status.completed': 'Completed',
        'detail.status.failed': 'Incomplete',
        'detail.status.cancelled': 'Cancelled',
        'detail.status.interrupted': 'Interrupted',
        'detail.status.unknown': 'Processing',
        'detail.progress': 'Progress',
        'detail.indeterminate': 'Indeterminate (verifying)',
        'detail.unknown': 'Unknown',
        'detail.downloaded': 'Downloaded',
        'detail.total': 'Total size',
        'detail.speed': 'Live speed',
        'detail.eta': 'Time remaining',
        'detail.waiting': 'Waiting for new data',
        'detail.noSpeed': 'Not available',
        'detail.mode': 'Transfer mode',
        'detail.mode.ranged': 'Ranged (parallel)',
        'detail.mode.single': 'Single connection',
        'detail.mode.probing': 'Probing',
        'detail.chunks': 'Completed chunks',
        'detail.connections': 'Concurrent connections',
        'detail.retries': 'Retry count',
        'detail.resumed': 'Reused data',
        'detail.errorCode': 'Error code',
        'detail.unnamed': 'Untitled download',
        'eta.seconds': '{n}s',
        'eta.minutes': '{m}m {s}s',
        'eta.hours': '{h}h {m}m',
      },
    };

    const STYLES = [
      '.dsh-rr-wrap { display: inline-flex; flex: none; max-width: min(44vw, 360px); min-width: 0; }',
      '.dsh-rr-pill { display: inline-flex; align-items: center; gap: 6px; min-width: 0; max-width: 100%; padding: 1px 8px; border: none; border-radius: var(--dsw-radius-sm); background: transparent; color: var(--dsw-alias-label-tertiary); font-family: inherit; font-size: calc(var(--dsh-content-font-size-secondary, 13px) - 1px); font-weight: 400; font-variant-numeric: tabular-nums; line-height: calc(20px + var(--dsh-content-font-delta-secondary, 0px)); white-space: nowrap; cursor: pointer; }',
      '.dsh-rr-pill:hover, .dsh-rr-pill[aria-expanded="true"] { background: var(--dsw-alias-interactive-bg-hover, rgba(127, 127, 127, 0.12)); }',
      '.dsh-rr-pill:focus-visible, .dsh-rr-detail-close:focus-visible { outline: 2px solid var(--dsw-alias-state-business-primary); outline-offset: 1px; }',
      '.dsh-rr-ring { display: block; flex: none; }',
      '.dsh-rr-track { fill: none; stroke: var(--dsw-alias-border-l3); stroke-width: 2; }',
      '.dsh-rr-fill { fill: none; stroke: var(--dsw-alias-state-business-primary); stroke-width: 2; stroke-linecap: round; transition: stroke-dasharray 300ms linear; }',
      '.dsh-rr-unknown .dsh-rr-fill { opacity: 0.35; }',
      '.dsh-rr-text { min-width: 0; overflow: hidden; text-overflow: ellipsis; }',
      '.dsh-rr-metric { flex: none; color: var(--dsw-alias-label-secondary); }',
      '.dsh-rr-sr { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0, 0, 0, 0); white-space: nowrap; border: 0; }',
      '.dsh-rr-detail { position: fixed; z-index: 1100; box-sizing: border-box; width: min(360px, calc(100vw - 24px)); margin: 0; inset: auto; padding: 12px; border: 0; border-radius: var(--dsw-radius-lg, 12px); background: var(--dsw-specific-menu, var(--dsw-alias-bg-base)); backdrop-filter: var(--dsw-menu-backdrop-filter, none); --dsw-elevation-stroke-color: var(--dsw-alias-border-l1); box-shadow: var(--dsw-elevation-prominent, 0 8px 24px rgba(0, 0, 0, 0.18)); color: var(--dsw-alias-label-secondary); font-family: inherit; font-size: 12px; line-height: 20px; text-align: left; white-space: normal; cursor: default; overflow-x: hidden; overflow-y: auto; }',
      '.dsh-rr-detail-head { display: flex; align-items: center; justify-content: space-between; gap: 12px; color: var(--dsw-alias-label-primary); font-weight: 500; }',
      '.dsh-rr-detail-actions { display: inline-flex; align-items: center; gap: 6px; flex: none; }',
      '.dsh-rr-detail-count { color: var(--dsw-alias-label-tertiary); font-weight: 400; font-variant-numeric: tabular-nums; white-space: nowrap; }',
      '.dsh-rr-detail-close { display: inline-flex; align-items: center; justify-content: center; flex: none; width: 24px; height: 24px; padding: 0; border: none; border-radius: 6px; background: transparent; color: var(--dsw-alias-label-secondary); font-family: inherit; font-size: 18px; line-height: 1; cursor: pointer; }',
      '.dsh-rr-detail-close:hover { background: var(--dsw-alias-interactive-bg-hover, rgba(127, 127, 127, 0.12)); color: var(--dsw-alias-label-primary); }',
      '.dsh-rr-job { padding-top: 10px; }',
      '.dsh-rr-job + .dsh-rr-job { margin-top: 10px; border-top: 1px solid var(--dsw-alias-border-l1, rgba(127, 127, 127, 0.2)); }',
      '.dsh-rr-job-name { display: block; color: var(--dsw-alias-label-primary); font-weight: 500; overflow-wrap: anywhere; }',
      '.dsh-rr-rows { display: grid; gap: 2px; margin: 6px 0 0; }',
      '.dsh-rr-row { display: flex; align-items: baseline; justify-content: space-between; gap: 16px; }',
      '.dsh-rr-row dt { flex: none; margin: 0; color: var(--dsw-alias-label-secondary); }',
      '.dsh-rr-row dd { min-width: 0; margin: 0; color: var(--dsw-alias-label-primary); font-variant-numeric: tabular-nums; overflow-wrap: anywhere; text-align: right; }',
      '@media (prefers-reduced-motion: reduce) { .dsh-rr-fill { transition: none; } }',
      '@media (max-width: 560px) { .dsh-rr-wrap { max-width: 34vw; } .dsh-rr-extra { display: none; } }',
    ].join('\n');

    function finiteNumber(value) {
      return typeof value === 'number' && Number.isFinite(value) ? value : null;
    }

    function clampPercent(value) {
      const number = finiteNumber(value);
      return number === null ? null : Math.max(0, Math.min(100, Math.round(number)));
    }

    function formatBytes(bytes) {
      const value = finiteNumber(bytes);
      if (value === null || value < 0) return '';
      const units = ['B', 'KB', 'MB', 'GB', 'TB'];
      let scaled = value;
      let unit = 0;
      while (scaled >= 1024 && unit < units.length - 1) {
        scaled /= 1024;
        unit += 1;
      }
      return unit === 0 ? `${Math.round(scaled)} B` : `${scaled.toFixed(unit === 1 ? 1 : 2)} ${units[unit]}`;
    }

    function formatEta(seconds, t) {
      const value = finiteNumber(seconds);
      if (value === null || value < 0) return '';
      const total = Math.max(1, Math.round(value));
      if (total < 60) return t('eta.seconds', { n: total });
      if (total < 3600) return t('eta.minutes', { m: Math.floor(total / 60), s: total % 60 });
      return t('eta.hours', { h: Math.floor(total / 3600), m: Math.floor((total % 3600) / 60) });
    }

    function ProgressRing({ percent }) {
      const known = percent !== null;
      const dash = `${RING_CIRCUMFERENCE * (known ? percent : 25) / 100} ${RING_CIRCUMFERENCE}`;
      return h('svg', {
        className: `dsh-rr-ring${known ? '' : ' dsh-rr-unknown'}`,
        viewBox: '0 0 14 14', width: 14, height: 14, 'aria-hidden': true,
      },
        h('circle', { className: 'dsh-rr-track', cx: 7, cy: 7, r: RING_RADIUS }),
        h('circle', {
          className: 'dsh-rr-fill', cx: 7, cy: 7, r: RING_RADIUS,
          strokeDasharray: dash, transform: 'rotate(-90 7 7)',
        }));
    }

    function activePercent(job) {
      // A full download buffer is not a measurement of the SHA-256 pass.
      if (job.status !== 'downloading') return null;
      if (job && job.percent !== null && job.percent !== undefined) return clampPercent(job.percent);
      const total = finiteNumber(job.totalBytes);
      const received = finiteNumber(job.receivedBytes);
      return total !== null && total > 0 && received !== null ? clampPercent((received / total) * 100) : null;
    }

    function summaryFor(jobs, active, t) {
      if (active.length === 0) {
        const job = jobs[0];
        const name = job.name || job.jobId || '';
        let outcome;
        let percent;
        if (job.status === 'completed') {
          outcome = t('dock.completed', { name });
          percent = 100;
        } else if (job.status === 'cancelled') {
          outcome = t('dock.cancelled', { name });
          percent = null;
        } else if (job.status === 'interrupted') {
          outcome = t('dock.interrupted', { name });
          percent = null;
        } else {
          outcome = t('dock.failed', { name });
          percent = null;
        }
        const reason = job.errorCode ? ` · ${job.errorCode}` : '';
        return {
          text: outcome,
          percent,
          metric: '',
          full: `${outcome}${reason}`,
          announcement: `${outcome}${reason}`,
        };
      }

      const single = active.length === 1 ? active[0] : null;
      const knownPercents = active.map(activePercent);
      let percent = null;
      if (knownPercents.every((value) => value !== null)) {
        const total = active.reduce((sum, job) => sum + (finiteNumber(job.totalBytes) || 0), 0);
        const received = active.reduce((sum, job) => sum + (finiteNumber(job.receivedBytes) || 0), 0);
        percent = total > 0 ? clampPercent((received / total) * 100) : Math.round(knownPercents.reduce((a, b) => a + b, 0) / active.length);
      }

      const parts = [];
      let text;
      if (single) {
        const name = single.name || single.jobId || '';
        if (single.status === 'verifying') {
          text = t('dock.verifying');
          parts.push(text);
        } else if (single.status === 'starting') {
          text = t('dock.preparing');
          parts.push(text, name);
        } else {
          text = name;
          parts.push(name);
          if (percent !== null) parts.push(`${percent}%`);
        }
      } else {
        text = t('dock.activeMany', { count: active.length });
        parts.push(text);
        if (percent !== null) parts.push(`${percent}%`);
      }

      const downloading = active.filter((job) => job.status === 'downloading');
      const allStalled = downloading.length > 0 && downloading.every((job) => job.stalled);
      const streaming = active.some((job) => !job.stalled);
      const speed = streaming
        ? active.reduce((sum, job) => sum + (job.stalled ? 0 : (finiteNumber(job.speedBytesPerSecond) || 0)), 0)
        : 0;
      const speedText = speed > 0 ? `${formatBytes(speed)}/s` : '';
      if (allStalled) parts.push(t('dock.stalled'));
      else if (speedText) parts.push(speedText);

      const remaining = active
        .filter((job) => job.status === 'downloading' && !job.stalled)
        .map((job) => finiteNumber(job.etaSeconds))
        .filter((value) => value !== null && value >= 0);
      const eta = !allStalled && remaining.length > 0 ? t('dock.eta', { eta: formatEta(Math.max(...remaining), t) }) : '';
      if (eta) parts.push(eta);
      const full = parts.join(' · ');
      return {
        text: allStalled ? `${text} · ${t('dock.stalled')}` : text,
        percent,
        metric: !allStalled && speedText ? speedText : '',
        full,
        announcement: allStalled ? t('dock.stalled') : '',
      };
    }

    function hasVisibleDockJobs(snapshot) {
      if (!snapshot || !Array.isArray(snapshot.jobs) || snapshot.jobs.length === 0) return false;
      return snapshot.jobs.some((job) => job.running)
        || snapshot.jobs.some((job) => typeof job.status === 'string');
    }

    function detailStatusLabel(job, t) {
      switch (job.status) {
        case 'starting': return t('detail.status.starting');
        case 'downloading': return t('detail.status.downloading');
        case 'verifying': return t('detail.status.verifying');
        case 'completed': return t('detail.status.completed');
        case 'failed': return t('detail.status.failed');
        case 'cancelled': return t('detail.status.cancelled');
        case 'interrupted': return t('detail.status.interrupted');
        default: return t('detail.status.unknown');
      }
    }

    function detailProgressLabel(job, t) {
      if (job.status === 'completed') return '100%';
      if (job.status === 'verifying') return t('detail.indeterminate');
      const value = finiteNumber(job.percent);
      if (value === null) return t('detail.unknown');
      const clamped = Math.max(0, Math.min(100, value));
      return `${Number.isInteger(clamped) ? clamped : clamped.toFixed(1)}%`;
    }

    /**
     * Browser-safe fields for the click-opened details panel. The host
     * projection deliberately omits URL, headers and destination paths.
     */
    function detailRowsFor(job, t) {
      const rows = [
        { key: 'status', label: t('detail.status'), value: detailStatusLabel(job, t) },
        { key: 'progress', label: t('detail.progress'), value: detailProgressLabel(job, t) },
        { key: 'downloaded', label: t('detail.downloaded'), value: formatBytes(job.receivedBytes) || t('detail.unknown') },
        { key: 'total', label: t('detail.total'), value: formatBytes(job.totalBytes) || t('detail.unknown') },
      ];
      if (job.status === 'downloading') {
        if (job.stalled) {
          rows.push({ key: 'speed', label: t('detail.speed'), value: t('detail.waiting') });
        } else {
          const speed = finiteNumber(job.speedBytesPerSecond);
          rows.push({
            key: 'speed',
            label: t('detail.speed'),
            value: speed !== null && speed > 0 ? `${formatBytes(speed)}/s` : t('detail.noSpeed'),
          });
          const eta = finiteNumber(job.etaSeconds);
          if (eta !== null && eta >= 0) {
            rows.push({ key: 'eta', label: t('detail.eta'), value: formatEta(eta, t) });
          }
        }
      }
      if (job.mode === 'ranged' || job.mode === 'single' || job.mode === 'probing') {
        rows.push({ key: 'mode', label: t('detail.mode'), value: t(`detail.mode.${job.mode}`) });
      }
      const chunksTotal = finiteNumber(job.chunksTotal);
      if (chunksTotal !== null && chunksTotal > 0) {
        const chunksDone = Math.max(0, finiteNumber(job.chunksDone) || 0);
        rows.push({ key: 'chunks', label: t('detail.chunks'), value: `${chunksDone} / ${chunksTotal}` });
      }
      const connections = finiteNumber(job.effectiveWorkers);
      if (connections !== null && connections > 0 && job.mode === 'ranged') {
        rows.push({ key: 'connections', label: t('detail.connections'), value: String(connections) });
      }
      const retries = finiteNumber(job.retryCount);
      if (retries !== null && retries > 0) {
        rows.push({ key: 'retries', label: t('detail.retries'), value: String(retries) });
      }
      const resumed = finiteNumber(job.resumedBytes);
      if (resumed !== null && resumed > 0) {
        rows.push({ key: 'resumed', label: t('detail.resumed'), value: formatBytes(resumed) });
      }
      if (job.errorCode) rows.push({ key: 'errorCode', label: t('detail.errorCode'), value: String(job.errorCode) });
      return rows;
    }

    function detailStyleFor(trigger) {
      if (!trigger || typeof window === 'undefined') return undefined;
      const rect = trigger.getBoundingClientRect();
      const viewportWidth = window.innerWidth || 0;
      const viewportHeight = window.innerHeight || 0;
      if (viewportWidth <= 0 || viewportHeight <= 0) return undefined;
      const margin = 12;
      const gap = 8;
      const width = Math.max(0, Math.min(360, viewportWidth - margin * 2));
      const left = Math.max(margin, Math.min(rect.right - width, viewportWidth - margin - width));
      const bottom = Math.max(margin, viewportHeight - rect.top + gap);
      const maxHeight = Math.max(120, Math.min(420, rect.top - gap - margin));
      return {
        left: `${Math.round(left)}px`,
        bottom: `${Math.round(bottom)}px`,
        width: `${Math.round(width)}px`,
        maxHeight: `${Math.round(maxHeight)}px`,
      };
    }

    function DownloadDock({ t }) {
      const [snapshot, setSnapshot] = useState(null);
      const [open, setOpen] = useState(false);
      const wrapRef = useRef(null);
      const triggerRef = useRef(null);
      const detailRef = useRef(null);
      const detailId = useId();

      useEffect(() => {
        let disposed = false;
        let failures = 0;
        let timer = null;
        let controller = null;
        let fetchTimer = null;

        async function refresh() {
          controller = typeof AbortController === 'function' ? new AbortController() : null;
          let timedOut = false;
          let delay = 3000;
          if (controller) {
            fetchTimer = setTimeout(() => {
              timedOut = true;
              controller.abort();
            }, FETCH_TIMEOUT_MS);
          }
          try {
            const response = await fetch(PROGRESS_URL, {
              method: 'GET',
              headers: { Accept: 'application/json' },
              credentials: 'same-origin',
              cache: 'no-store',
              signal: controller ? controller.signal : undefined,
            });
            if (!response.ok) throw new Error(`progress ${response.status}`);
            const data = await response.json();
            if (!data || data.ok !== true || !Array.isArray(data.jobs)) throw new Error('invalid progress payload');
            if (!disposed) {
              failures = 0;
              setSnapshot(data);
              delay = Number(data.activeCount) > 0 || data.jobs.some((job) => job.running) ? 1000 : 3000;
            }
          } catch (error) {
            if (!disposed && !(error && error.name === 'AbortError' && !timedOut)) {
              failures += 1;
              if (failures >= 3) setSnapshot(null);
              delay = 2000;
            }
          } finally {
            if (fetchTimer !== null) {
              clearTimeout(fetchTimer);
              fetchTimer = null;
            }
            if (!disposed) timer = setTimeout(refresh, delay);
          }
        }

        refresh();
        return () => {
          disposed = true;
          if (timer !== null) clearTimeout(timer);
          if (fetchTimer !== null) clearTimeout(fetchTimer);
          if (controller) controller.abort();
        };
      }, []);

      useEffect(() => {
        if (!open) return undefined;
        function closeOutside(event) {
          const root = wrapRef.current;
          if (root && event.target && !root.contains(event.target)) setOpen(false);
        }
        document.addEventListener('pointerdown', closeOutside, true);
        return () => document.removeEventListener('pointerdown', closeOutside, true);
      }, [open]);

      useEffect(() => {
        if (open && !hasVisibleDockJobs(snapshot)) setOpen(false);
      }, [open, snapshot]);

      useEffect(() => {
        if (!open) return undefined;
        const panel = detailRef.current;
        if (panel && typeof panel.showPopover === 'function' && !panel.matches(':popover-open')) {
          try { panel.showPopover(); } catch { /* fall back to fixed positioning */ }
        }
        return () => {
          if (panel && typeof panel.hidePopover === 'function' && panel.matches(':popover-open')) {
            try { panel.hidePopover(); } catch { /* panel was already dismissed */ }
          }
        };
      }, [open]);

      if (!hasVisibleDockJobs(snapshot)) return null;
      const active = snapshot.jobs.filter((job) => job.running);
      const summary = summaryFor(snapshot.jobs, active, t);
      const aria = t('dock.aria', { summary: summary.full });
      return h('div', {
        className: 'dsh-rr-wrap', ref: wrapRef,
        onKeyDown(event) {
          if (open && event.key === 'Escape') {
            event.preventDefault();
            event.stopPropagation();
            setOpen(false);
            if (triggerRef.current) triggerRef.current.focus();
          }
        },
      },
        h('button', {
          type: 'button', className: 'dsh-rr-pill', ref: triggerRef, title: summary.full,
          'aria-label': aria, 'aria-haspopup': 'dialog', 'aria-expanded': open ? 'true' : 'false',
          'aria-controls': open ? detailId : undefined,
          onClick() { setOpen((value) => !value); },
        },
          h(ProgressRing, { percent: summary.percent }),
          h('span', { className: 'dsh-rr-text' }, summary.text),
          summary.metric ? h('span', { className: 'dsh-rr-metric dsh-rr-extra' }, summary.metric) : null),
        open ? h('div', {
          id: detailId, className: 'dsh-rr-detail', role: 'dialog', 'aria-label': t('detail.title'),
          popover: 'manual', ref: detailRef,
          style: detailStyleFor(triggerRef.current),
        },
          h('div', { className: 'dsh-rr-detail-head' },
            h('span', null, t('detail.title')),
            h('div', { className: 'dsh-rr-detail-actions' },
              active.length > 1 ? h('span', { className: 'dsh-rr-detail-count' }, t('dock.activeMany', { count: active.length })) : null,
              h('button', {
                type: 'button', className: 'dsh-rr-detail-close', title: t('detail.close'), 'aria-label': t('detail.close'),
                onClick() {
                  setOpen(false);
                  if (triggerRef.current) triggerRef.current.focus();
                },
              }, '×'))),
          snapshot.jobs.map((job, index) => h('section', {
            key: job.jobId || `${job.name || 'download'}-${index}`, className: 'dsh-rr-job',
          },
            h('div', { className: 'dsh-rr-job-name' }, job.name || job.jobId || t('detail.unnamed')),
            h('dl', { className: 'dsh-rr-rows' }, detailRowsFor(job, t).map((row) => h('div', {
              key: row.key, className: 'dsh-rr-row',
            },
              h('dt', null, row.label),
              h('dd', null, row.value))))))) : null,
        h('span', {
          className: 'dsh-rr-sr', role: 'status', 'aria-live': 'polite', 'aria-atomic': true,
        }, summary.announcement));
    }

    return {
      inject: ['slots', 'locale'],
      apply(ctx) {
        ctx.effect(() => {
          const style = document.createElement('style');
          style.setAttribute('data-plugin', 'dsh-rerank-resume');
          style.textContent = STYLES;
          document.head.appendChild(style);
          return () => { style.remove(); };
        }, 'rerank-resume: install download progress styles');
        ctx.effect(() => ctx.locale.register(NS, LOCALES), 'rerank-resume: register download progress locales');
        ctx.slots.inject('conversation.composer.dock', () => ctx.slots.register({
          name: 'conversation.composer.dock',
          id: 'rerank-resume-download-progress',
          order: 5,
          locale: NS,
        }, DownloadDock));
      },
    };
  },
});
