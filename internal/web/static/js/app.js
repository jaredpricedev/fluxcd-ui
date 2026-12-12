// Small, zero-dependency client-side behaviors; everything else is driven by htmx.
(() => {
  // --- Visibility-aware SSE wrapper ---
  // Plain HTTP/1.1 browsers cap connections at 6 per origin. Keeping EventSource
  // open in background tabs or across navigations starves clicks and spins forever.
  // Connect only while the tab is visible and close immediately on hide/unload.
  const managedSources = new Set();
  const createManagedEventSource = (url) => {
    let real = null;
    let permanentlyClosed = false;
    let onopen = null;
    let onerror = null;
    const listeners = [];

    const attach = () => {
      if (real || permanentlyClosed || document.hidden) return;
      real = new EventSource(url, { withCredentials: true });
      real.onopen = (e) => { if (onopen) onopen(e); };
      real.onerror = (e) => {
        if (real && real.readyState === EventSource.CLOSED) {
          managedSources.delete(ctrl);
        }
        if (onerror) onerror(e);
      };
      listeners.forEach(({ type, fn }) => real.addEventListener(type, fn));
    };
    const detach = () => {
      if (!real) return;
      real.onopen = null;
      real.onerror = null;
      real.close();
      real = null;
    };

    const proxy = {
      get readyState() {
        if (permanentlyClosed) return EventSource.CLOSED;
        return real ? real.readyState : EventSource.CONNECTING;
      },
      set onopen(fn) { onopen = fn; },
      get onopen() { return onopen; },
      set onerror(fn) { onerror = fn; },
      get onerror() { return onerror; },
      addEventListener(type, fn) {
        listeners.push({ type, fn });
        if (real) real.addEventListener(type, fn);
      },
      removeEventListener(type, fn) {
        for (let i = listeners.length - 1; i >= 0; i--) {
          if (listeners[i].type === type && listeners[i].fn === fn) listeners.splice(i, 1);
        }
        if (real) real.removeEventListener(type, fn);
      },
      close() {
        permanentlyClosed = true;
        detach();
        managedSources.delete(ctrl);
      },
    };
    const ctrl = { attach, detach };
    managedSources.add(ctrl);
    if (!document.hidden) attach();
    return proxy;
  };
  if (window.htmx) {
    window.htmx.createEventSource = createManagedEventSource;
  }
  const closeAllSSE = () => managedSources.forEach((c) => c.detach());
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) closeAllSSE();
    else {
      managedSources.forEach((c) => c.attach());
      // Polled panels skipped their ticks while hidden: catch up now.
      if (window.htmx) document.querySelectorAll('[data-poll-visible]').forEach((el) => window.htmx.trigger(el, 'visible:refresh'));
    }
  });
  // Polled panels ([data-poll-visible]) pause while the tab is hidden. This
  // can't be an hx-trigger filter ("every 30s [!document.hidden]"): filters
  // are evaluated as JavaScript, which the CSP and allowEval:false forbid.
  document.addEventListener('htmx:beforeRequest', (e) => {
    if ((document.hidden || review?.open) && e.detail.elt.hasAttribute('data-poll-visible')) e.preventDefault();
  });
  window.addEventListener('pagehide', closeAllSSE);
  window.addEventListener('beforeunload', closeAllSSE);
  window.addEventListener('pageshow', (e) => {
    if (e.persisted && !document.hidden) managedSources.forEach((c) => c.attach());
  });

  const clusterParam = () => {
    const c = document.body.dataset.cluster || '';
    return c ? `?cluster=${encodeURIComponent(c)}` : '';
  };

  const closeDrawer = () => {
    document.getElementById('drawer')?.replaceChildren();
    const u = new URL(location.href);
    if (u.searchParams.has('inspect')) {
      u.searchParams.delete('inspect');
      history.replaceState(null, '', u.pathname + u.search);
    }
  };

  const closeModal = () => document.getElementById('modal')?.replaceChildren();

  // The desktop rail can stay collapsed across pages. On small screens it's
  // an overlay, so the content behind it must not receive keyboard focus.
  const wide = matchMedia('(min-width: 64rem)');
  const navToggle = document.getElementById('nav-toggle');
  const sidebar = document.getElementById('sidebar');
  const syncNav = () => {
    const open = document.body.classList.contains('nav-open');
    navToggle?.setAttribute('aria-expanded', String(wide.matches ? !document.body.classList.contains('nav-collapsed') : open));
    document.querySelectorAll('#topbar, #filters, #main').forEach(el => { el.inert = open; });
  };
  const hideNav = () => {
    if (!document.body.classList.contains('nav-open')) return;
    document.body.classList.remove('nav-open');
    syncNav();
    navToggle?.focus();
  };
  const toggleNav = () => {
    if (wide.matches) {
      const collapsed = document.body.classList.toggle('nav-collapsed');
      try { localStorage.setItem('fluxcd-ui:collapsed', String(collapsed)); } catch {}
      syncNav();
    } else if (document.body.classList.contains('nav-open')) {
      hideNav();
    } else {
      document.body.classList.add('nav-open');
      syncNav();
      sidebar?.querySelector('[data-nav-toggle]')?.focus();
    }
  };
  try {
    document.body.classList.toggle('nav-collapsed', localStorage.getItem('fluxcd-ui:collapsed') === 'true');
  } catch {}
  syncNav();
  wide.addEventListener('change', () => { hideNav(); syncNav(); });
  const shortcuts = document.getElementById('shortcuts');
  const showShortcuts = () => {
    hideNav();
    shortcuts?.showModal();
  };
  if (/Mac|iPhone|iPad/.test(navigator.platform)) {
    document.querySelectorAll('[data-search-keys]').forEach(el => { el.textContent = '⌘ K'; });
  }

  // Keep view preferences outside the fragment replaced by SSE and polling.
  const home = document.getElementById('home-body');
  let mapMode = 'map', severity = '', inboxScroll = 0;
  const syncHome = () => {
    if (!home) return;
    home.querySelectorAll('[data-map-mode]').forEach(btn => {
      btn.setAttribute('aria-pressed', String(btn.dataset.mapMode === mapMode));
    });
    home.querySelector('.map-list').hidden = mapMode !== 'list';
    home.querySelector('.map-canvas').hidden = home.querySelector('.map-key').hidden = mapMode !== 'map';
    const filter = document.getElementById('severity');
    if (!filter) return;
    filter.value = severity;
    const list = document.getElementById('inbox-list');
    let count = 0;
    list.querySelectorAll('[data-severity]').forEach(row => {
      row.hidden = Boolean(severity && row.dataset.severity !== severity);
      if (!row.hidden) count++;
    });
    home.querySelector('.count').textContent = String(count);
    document.getElementById('empty-inbox').hidden = count !== 0;
    list.hidden = count === 0;
    list.scrollTop = inboxScroll;
  };
  if (home) {
    home.addEventListener('htmx:beforeSwap', e => {
      if (e.detail.target === home) inboxScroll = document.getElementById('inbox-list')?.scrollTop || 0;
    });
    home.addEventListener('htmx:afterSwap', e => {
      if (e.detail.target === home) syncHome();
    });
    home.addEventListener('htmx:afterRequest', e => {
      if (e.detail.elt === home) document.getElementById('home-error').hidden = e.detail.successful;
    });
    home.addEventListener('click', e => {
      const mode = e.target.closest('[data-map-mode]');
      if (mode) {
        mapMode = mode.dataset.mapMode;
        inboxScroll = document.getElementById('inbox-list')?.scrollTop || 0;
        syncHome();
      }
      if (e.target.closest('[data-refresh-home]')) htmx.trigger(home, 'visible:refresh');
    });
    home.addEventListener('change', e => {
      if (e.target.id !== 'severity') return;
      severity = e.target.value;
      inboxScroll = 0;
      syncHome();
    });
  }

  // --- Theme toggle (cookie-backed so server renders without flash) ---
  const toggleTheme = () => {
    const root = document.documentElement;
    const current = root.dataset.theme || (matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
    const next = current === 'dark' ? 'light' : 'dark';
    root.dataset.theme = next;
    const secure = location.protocol === 'https:' ? '; Secure' : '';
    document.cookie = `theme=${next}; Path=/; Max-Age=31536000; SameSite=Lax${secure}`;
  };

  // --- Watchlist / Favorites (localStorage) ---
  const watchKey = () => `fluxcd-ui:watchlist:${document.body.dataset.cluster || 'default'}`;
  const getWatchlist = () => {
    try { return JSON.parse(localStorage.getItem(watchKey()) || '[]'); } catch { return []; }
  };
  const saveWatchlist = (items) => {
    try { localStorage.setItem(watchKey(), JSON.stringify(items)); } catch {}
  };
  const renderWatchlist = () => {
    const items = getWatchlist();
    const bar = document.getElementById('watchlist-bar');
    const container = document.getElementById('watchlist-items');
    document.querySelectorAll('[data-star]').forEach((btn) => {
      const id = btn.dataset.star;
      btn.dataset.starred = String(items.some(x => x.id === id));
      btn.setAttribute('aria-pressed', btn.dataset.starred);
    });
    if (!bar || !container) return;
    if (items.length === 0) {
      bar.classList.add('hidden');
      bar.classList.remove('flex');
      return;
    }
    bar.classList.remove('hidden');
    bar.classList.add('flex');
    container.replaceChildren();
    items.forEach((it) => {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'inline-flex items-center gap-1.5 rounded-full border border-indigo-200 bg-white px-2.5 py-0.5 font-mono text-xs text-indigo-700 hover:bg-indigo-50 dark:border-indigo-500/30 dark:bg-slate-900 dark:text-indigo-300';
      btn.textContent = `★ ${it.label}`;
      btn.addEventListener('click', () => {
        htmx.ajax('GET', `/objects/${it.id}${clusterParam()}`, { target: '#drawer', swap: 'innerHTML' });
      });
      container.appendChild(btn);
    });
  };
  const toggleStar = (id, label) => {
    const items = getWatchlist();
    const idx = items.findIndex((x) => x.id === id);
    if (idx >= 0) items.splice(idx, 1);
    else items.push({ id, label });
    saveWatchlist(items);
    renderWatchlist();
  };

  // A read-only server plan precedes each write. Promotions have their own
  // full manifest review, including the digests checked again on submission.
  const review = document.getElementById('change-review');
  const previewChange = async (path, body) => {
    if (!review || review.open) return;
    const accept = review.querySelector('[data-confirm]');
    const note = review.querySelector('[data-note]');
    const rows = review.querySelector('tbody');
    const title = review.querySelector('h2');
    const controller = new AbortController();
    let fingerprint;
    title.textContent = 'Review changes';
    rows.replaceChildren();
    note.textContent = 'Reading current state…';
    accept.disabled = true;
    accept.textContent = 'Confirm';
    review.returnValue = '';
    const answer = new Promise(resolve => {
      review.addEventListener('close', () => {
        controller.abort();
        resolve(review.returnValue === 'apply' ? fingerprint : undefined);
      }, { once: true });
    });
    review.showModal();
    fetch('/preview' + path, { method: 'POST', body, signal: controller.signal })
      .then(async response => {
        if (!response.ok) throw new Error(await response.text());
        const plan = await response.json();
        if (controller.signal.aborted) return;
        fingerprint = response.headers.get('X-Flux-Preview');
        if (!fingerprint || !plan.Rows?.length) throw new Error('No changes available.');
        title.textContent = 'Review ' + plan.Action + (plan.Cluster ? ' · ' + plan.Cluster : '');
        for (const row of plan.Rows) {
          const tr = rows.insertRow();
          for (const value of [row.Target, row.Field, row.Before, row.After]) tr.insertCell().textContent = value;
        }
        note.textContent = plan.Note || 'Check each target before confirming.';
        accept.textContent = 'Confirm ' + plan.Action;
        accept.disabled = false;
      }).catch(error => {
        if (!controller.signal.aborted) note.textContent = 'Unable to preview. ' + error.message;
      });
    return answer;
  };

  const reviewed = new WeakMap();
  document.addEventListener('htmx:confirm', async e => {
    const { verb, path, elt, issueRequest } = e.detail;
    if (verb !== 'post' || path === '/demo/push' || path === '/promotions/execute') return;
    e.preventDefault();
    const form = elt.closest('form');
    if (form && !form.reportValidity()) return;
    const body = new URLSearchParams(form ? new FormData(form) : undefined);
    const comment = elt.hasAttribute('hx-include') && elt.closest('#release-inspector')
      ? document.querySelector(elt.getAttribute('hx-include')) : null;
    if (comment) body.set('comment', comment.value);
    const key = await previewChange(path, body);
    if (!key || !elt.isConnected) return;
    reviewed.set(elt, key);
    issueRequest(true);
    reviewed.delete(elt);
  });
  document.addEventListener('htmx:configRequest', e => {
    const key = reviewed.get(e.detail.elt);
    if (key) e.detail.headers['X-Flux-Preview'] = key;
  });

  // --- Bulk Selection Bar ---
  // Reapply selection on a live row swap, but never across a filter change.
  const selectedRows = new Set();
  const syncBulkBar = () => {
    const bar = document.getElementById('bulk-bar');
    const count = document.getElementById('bulk-count');
    if (!bar || !count) return;
    const checked = document.querySelectorAll('[data-bulk-item]:checked');
    selectedRows.clear();
    checked.forEach(el => selectedRows.add(el.value));
    count.textContent = String(checked.length);
    // Resuming a source a freeze gate holds would defeat the gate: the
    // server refuses it, so the bar does not offer it.
    const resume = bar.querySelector('[data-bulk-action="resume"]');
    if (resume) {
      const held = Array.from(checked).some((el) => el.hasAttribute('data-gate-hold'));
      resume.disabled = held;
      resume.title = held ? 'A selected source is held by a freeze gate: use Release gate on Releases' : '';
    }
    if (checked.length > 0) {
      bar.classList.remove('hidden');
      bar.classList.add('flex');
    } else {
      bar.classList.add('hidden');
      bar.classList.remove('flex');
    }
  };
  // Don't depend on receiving a watch event for our own writes. Fetch
  // affected rows again after the informer has had time to catch up.
  const refreshResources = (kinds) => {
    const drawer = document.getElementById('drawer-body');
    for (const ms of [350, 2000]) setTimeout(() => {
      if (drawer?.isConnected && kinds.some(kind => drawer.getAttribute('hx-get')?.startsWith('/objects/' + kind + '/'))) {
        htmx.trigger(drawer, 'visible:refresh');
      }
      if (!document.getElementById('filters')) return;
      for (const id of ['summary', ...kinds.map(kind => 'rows-' + kind)]) {
        const panel = document.getElementById(id);
        if (panel) htmx.trigger(panel, 'visible:refresh');
      }
    }, ms);
  };
  document.addEventListener('htmx:afterRequest', e => {
    const { requestConfig, successful } = e.detail;
    if (!successful || requestConfig?.verb !== 'post') return;
    const kind = requestConfig.path.match(/^\/objects\/([^/]+)\//)?.[1];
    if (kind) refreshResources([kind]);
    if (document.getElementById('main')?.hasAttribute('data-poll-visible')) {
      htmx.trigger('#main', 'visible:refresh');
    }
  });
  const runBulkAction = async (action) => {
    const values = Array.from(document.querySelectorAll('[data-bulk-item]:checked')).map((el) => el.value);
    if (!values.length) return;
    const body = new URLSearchParams();
    values.forEach((v) => body.append('item', v));
    const path = `/objects/bulk/${action}${clusterParam()}`;
    const key = await previewChange(path, body);
    if (!key) return;
    fetch(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded', 'X-Flux-Preview': key },
      body: body.toString(),
    }).then((r) => r.text()).then((html) => {
      const tmp = document.createElement('div');
      tmp.innerHTML = html;
      const toast = tmp.querySelector('[data-toast]');
      if (toast) {
        document.getElementById('toasts')?.appendChild(toast);
        setTimeout(() => toast.remove(), 6000);
      }
      document.querySelectorAll('[data-bulk-item]:checked').forEach((el) => { el.checked = false; });
      syncBulkBar();
      refreshResources([...new Set(values.map(v => v.split('/')[0]))]);
    });
  };

  // --- Cmd+K Command Palette ---
  const cmdk = () => document.getElementById('cmdk');
  const cmdkInput = () => document.getElementById('cmdk-input');
  const cmdkResults = () => document.getElementById('cmdk-results');
  let cmdkTimer = null, priorFocus = null;

  const openCmdk = () => {
    const el = cmdk();
    if (!el) return;
    hideNav();
    priorFocus = document.activeElement;
    el.classList.remove('hidden');
    el.classList.add('flex');
    const inp = cmdkInput();
    inp.value = '';
    inp.focus();
    pendingCmdk();
    loadCmdk('');
  };
  const closeCmdk = () => {
    const el = cmdk();
    if (!el) return;
    clearTimeout(cmdkTimer);
    cmdkSeq++;
    el.classList.add('hidden');
    el.classList.remove('flex');
    priorFocus?.focus({ preventScroll: true });
  };
  // Keyboard navigation: ArrowUp/ArrowDown move the highlight, Enter opens it.
  let cmdkActive = 0;
  const setCmdkActive = (i) => {
    const items = cmdkResults()?.querySelectorAll('[data-cmdk-item]') || [];
    if (!items.length) return;
    cmdkActive = (i + items.length) % items.length;
    items.forEach((el, j) => el.setAttribute('aria-selected', j === cmdkActive ? 'true' : 'false'));
    cmdkInput().setAttribute('aria-activedescendant', items[cmdkActive].id);
    items[cmdkActive].scrollIntoView({ block: 'nearest' });
  };
  let cmdkSeq = 0;
  // Pages are matched here; apps, clusters and Flux objects of every
  // cluster come from /api/palette.
  const cmdkPages = [
    ['Overview', '/', 'Fleet home, needs attention, activity'],
    ['Applications', '/apps', 'Apps across environments'],
    ['Releases', '/promotions', 'Pipelines, approvals, promotions'],
    ['Compare', '/compare', 'Compare environments and versions'],
    ['Resources', '/resources', 'Flux objects of one cluster'],
    ['Topology', '/topology', 'Dependency graph and blast radius'],
    ['Insights', '/insights', 'DORA metrics and deployment history'],
    ['Automation', '/automation', 'Image automation, notifications, operator'],
    ['Audit', '/audit', 'Who did what, when'],
  ];
  const stateDot = (st) => ({
    Ready: 'bg-emerald-500', Failed: 'bg-red-500', Progressing: 'bg-sky-500', Suspended: 'bg-amber-400',
    connected: 'bg-emerald-500', disconnected: 'bg-red-500', frozen: 'bg-sky-400',
  }[st] || 'bg-slate-400');
  const cmdkRow = (res, { badge, title, sub, right, dot, run }) => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'flex w-full items-center justify-between gap-3 px-4 py-2 text-left focus:outline-none aria-selected:bg-indigo-50 dark:aria-selected:bg-indigo-500/15';
    const left = document.createElement('div');
    left.className = 'flex min-w-0 items-center gap-2.5';
    if (dot) {
      const d = document.createElement('span');
      d.className = `size-2 shrink-0 rounded-full ${stateDot(dot)}`;
      left.appendChild(d);
    }
    if (badge) {
      const b = document.createElement('span');
      b.className = 'shrink-0 rounded bg-slate-100 px-1.5 py-0.5 font-mono text-[10px] text-slate-600 dark:bg-slate-800 dark:text-slate-300';
      b.textContent = badge;
      left.appendChild(b);
    }
    const txt = document.createElement('div');
    txt.className = 'min-w-0';
    const t = document.createElement('p');
    t.className = 'truncate font-medium';
    t.textContent = title;
    txt.appendChild(t);
    if (sub) {
      const s2 = document.createElement('p');
      s2.className = 'truncate text-[11px] text-slate-500';
      s2.textContent = sub;
      txt.appendChild(s2);
    }
    left.appendChild(txt);
    btn.appendChild(left);
    if (right) {
      const r = document.createElement('span');
      r.className = 'shrink-0 font-mono text-xs text-slate-400';
      r.textContent = right;
      btn.appendChild(r);
    }
    btn.tabIndex = -1;
    btn.id = 'result-' + res.childElementCount;
    btn.dataset.cmdkItem = '';
    btn.setAttribute('role', 'option');
    btn.addEventListener('pointermove', () => {
      if (btn.getAttribute('aria-selected') !== 'true') setCmdkActive(Array.from(res.querySelectorAll('[data-cmdk-item]')).indexOf(btn));
    });
    btn.addEventListener('click', () => { closeCmdk(); run(); });
    res.appendChild(btn);
  };
  const cmdkGroup = (res, label) => {
    const h = document.createElement('p');
    h.className = 'bg-slate-50/80 px-4 pt-2.5 pb-1 text-[10px] font-semibold tracking-wider text-slate-400 uppercase dark:bg-slate-950/40';
    h.textContent = label;
    res.appendChild(h);
  };
  const pendingCmdk = () => {
    // Invalidate the last request immediately, including the debounce window.
    cmdkSeq++;
    cmdkInput().removeAttribute('aria-activedescendant');
    cmdkResults().replaceChildren();
    cmdkGroup(cmdkResults(), 'Searching…');
  };
  const loadCmdk = (q) => {
    const res = cmdkResults();
    if (!res) return;
    const needle = q.trim().toLowerCase();
    const seq = ++cmdkSeq;
    fetch(`/api/palette?${new URLSearchParams({ q }).toString()}`)
      .then((r) => {
        if (!r.ok) throw new Error('Search failed');
        return r.json();
      })
      .then((data) => {
        if (seq !== cmdkSeq) return; // a newer query is in flight
        res.replaceChildren();
        const pages = cmdkPages.filter(([name, , hint]) => !needle || `${name} ${hint}`.toLowerCase().includes(needle));
        if (pages.length) {
          cmdkGroup(res, 'Go to');
          pages.forEach(([name, href, hint]) => {
            const scoped = ['/resources', '/topology', '/automation', '/audit'].includes(href);
            cmdkRow(res, { title: name, sub: hint, right: '↵', run: () => { location.href = href + (scoped ? clusterParam() : ''); } });
          });
        }
        if (data.apps?.length) {
          cmdkGroup(res, 'Apps');
          data.apps.forEach((a) => cmdkRow(res, { dot: a.state, title: a.key, sub: a.where, right: a.version, run: () => { location.href = a.url; } }));
        }
        if (data.clusters?.length) {
          cmdkGroup(res, 'Clusters');
          data.clusters.forEach((c) => cmdkRow(res, { dot: c.state, badge: c.tier, title: c.name, sub: `${c.display} · ${c.state}`, right: 'open', run: () => { location.href = `/resources?cluster=${encodeURIComponent(c.name)}`; } }));
        }
        if (data.objects?.length) {
          cmdkGroup(res, 'Flux objects');
          data.objects.forEach((it) => cmdkRow(res, {
            dot: it.state, badge: it.kind, title: `${it.namespace}/${it.name}`, sub: it.cluster, right: it.revision,
            run: () => htmx.ajax('GET', it.url, { target: '#drawer', swap: 'innerHTML' }),
          }));
        }
        if (!needle || 'toggle theme dark light'.includes(needle)) {
          cmdkGroup(res, 'Actions');
          cmdkRow(res, { title: 'Toggle light / dark theme', right: '', run: toggleTheme });
        }
        if (!res.childElementCount) {
          const p = document.createElement('p');
          p.className = 'p-6 text-center text-xs text-slate-500';
          p.textContent = 'Nothing matches. Try an app, a cluster, a version or a namespace.';
          res.appendChild(p);
          return;
        }
        setCmdkActive(0);
      })
      .catch(() => {
        if (seq !== cmdkSeq) return;
        res.replaceChildren();
        cmdkGroup(res, 'Search unavailable. Try again.');
      });
  };

  // --- SVG Topology Pan, Zoom, Minimap & 0ms Hover Lineage ---
  let zoom = 1, panX = 0, panY = 0, dragging = false, moved = false;
  let dragStartX = 0, dragStartY = 0, downX = 0, downY = 0, rafId = 0;
  let minimapScale = 1, minimapOffX = 0, minimapOffY = 0, minimapVpRect = null;

  const updateMinimapViewport = () => {
    if (!minimapVpRect) return;
    const vp = document.getElementById('topology-viewport');
    if (!vp) return;
    const vw = vp.clientWidth || 800;
    const vh = vp.clientHeight || 500;
    const x = minimapOffX + (-panX / zoom) * minimapScale;
    const y = minimapOffY + (-panY / zoom) * minimapScale;
    const w = Math.max(8, (vw / zoom) * minimapScale);
    const h = Math.max(6, (vh / zoom) * minimapScale);
    minimapVpRect.setAttribute('x', x.toFixed(1));
    minimapVpRect.setAttribute('y', y.toFixed(1));
    minimapVpRect.setAttribute('width', w.toFixed(1));
    minimapVpRect.setAttribute('height', h.toFixed(1));
  };

  const flushTransform = () => {
    rafId = 0;
    const canvas = document.getElementById('topology-canvas');
    if (canvas) canvas.style.transform = `translate3d(${panX.toFixed(1)}px,${panY.toFixed(1)}px,0) scale(${zoom.toFixed(3)})`;
    const lbl = document.getElementById('topology-zoom-label');
    if (lbl) lbl.textContent = `${Math.round(zoom * 100)}%`;
    updateMinimapViewport();
  };
  const applyTransform = () => {
    if (!rafId) rafId = requestAnimationFrame(flushTransform);
  };
  const fitTopology = (minReadable) => {
    const vp = document.getElementById('topology-viewport');
    if (!vp) return;
    const gw = Number(vp.dataset.graphW) || 600;
    const gh = Number(vp.dataset.graphH) || 400;
    const vw = vp.clientWidth || 800;
    const vh = vp.clientHeight || 500;
    const pad = 20;
    const rawFit = Math.min((vw - pad * 2) / gw, (vh - pad * 2) / gh, 1);
    zoom = minReadable ? Math.max(0.75, rawFit) : Math.max(0.1, rawFit);
    panX = gw * zoom < vw ? (vw - gw * zoom) / 2 : pad;
    panY = gh * zoom < vh ? (vh - gh * zoom) / 2 : pad;
    flushTransform();
  };

  const initTopology = () => {
    // 1. Live stack text filter + status tabs (used in both DAG sidebar & Stacks Health Map).
    const stackFilter = document.querySelector('[data-topology-stack-filter]');
    const stackTabs = Array.from(document.querySelectorAll('[data-stack-tab]'));
    let activeStackTab = 'all';
    const applyStackFilters = () => {
      const q = (stackFilter?.value || '').trim().toLowerCase();
      document.querySelectorAll('[data-stack-item]').forEach((el) => {
        const hay = (el.dataset.stackItem || '').toLowerCase();
        const hasErr = el.dataset.stackErrors === '1';
        const hasHeld = el.dataset.stackHeld === '1';
        let tabOk = true;
        if (activeStackTab === 'errors') tabOk = hasErr;
        else if (activeStackTab === 'held') tabOk = hasHeld;
        else if (activeStackTab === 'healthy') tabOk = !hasErr;
        el.classList.toggle('hidden', !tabOk || (q !== '' && !hay.includes(q)));
      });
    };
    stackFilter?.addEventListener('input', applyStackFilters);
    stackTabs.forEach((btn) => {
      btn.addEventListener('click', () => {
        activeStackTab = btn.dataset.stackTab || 'all';
        stackTabs.forEach((b) => {
          const on = b === btn;
          b.classList.toggle('bg-indigo-600', on);
          b.classList.toggle('text-white', on);
          b.classList.toggle('bg-white', !on && b.classList.contains('border'));
          b.classList.toggle('bg-slate-100', !on && !b.classList.contains('border'));
          b.classList.toggle('text-slate-600', !on);
          b.classList.toggle('dark:bg-slate-900', !on && b.classList.contains('border'));
          b.classList.toggle('dark:bg-slate-800', !on && !b.classList.contains('border'));
          b.classList.toggle('dark:text-slate-300', !on);
        });
        applyStackFilters();
      });
    });

    const vp = document.getElementById('topology-viewport');
    if (!vp) return;

    // 2. Build interactive SVG minimap.
    const mmSvg = document.getElementById('topology-minimap-svg');
    const gw = Number(vp.dataset.graphW) || 600;
    const gh = Number(vp.dataset.graphH) || 400;
    const nodeEls = Array.from(vp.querySelectorAll('[data-node-id]'));
    const edgeEls = Array.from(vp.querySelectorAll('[data-edge-from]'));
    if (mmSvg && nodeEls.length > 0) {
      const svgNS = 'http://www.w3.org/2000/svg';
      const mw = Number(mmSvg.getAttribute('width')) || 168;
      const mh = Number(mmSvg.getAttribute('height')) || 104;
      const pad = 4;
      minimapScale = Math.min((mw - pad * 2) / gw, (mh - pad * 2) / gh);
      minimapOffX = (mw - gw * minimapScale) / 2;
      minimapOffY = (mh - gh * minimapScale) / 2;
      const frag = document.createDocumentFragment();
      nodeEls.forEach((g) => {
        const r = document.createElementNS(svgNS, 'rect');
        r.setAttribute('x', (minimapOffX + Number(g.dataset.nodeX) * minimapScale).toFixed(1));
        r.setAttribute('y', (minimapOffY + Number(g.dataset.nodeY) * minimapScale).toFixed(1));
        r.setAttribute('width', Math.max(2.5, Number(g.dataset.nodeW) * minimapScale).toFixed(1));
        r.setAttribute('height', Math.max(2, Number(g.dataset.nodeH) * minimapScale).toFixed(1));
        r.setAttribute('rx', '1');
        r.setAttribute('fill', g.dataset.nodeColor || '#64748b');
        r.setAttribute('fill-opacity', '0.8');
        frag.appendChild(r);
      });
      minimapVpRect = document.createElementNS(svgNS, 'rect');
      minimapVpRect.setAttribute('rx', '2');
      minimapVpRect.setAttribute('fill', '#6366f1');
      minimapVpRect.setAttribute('fill-opacity', '0.14');
      minimapVpRect.setAttribute('stroke', '#6366f1');
      minimapVpRect.setAttribute('stroke-width', '1.25');
      frag.appendChild(minimapVpRect);
      mmSvg.appendChild(frag);

      let mmDragging = false;
      const panFromMinimap = (e) => {
        const rect = mmSvg.getBoundingClientRect();
        const gx = (e.clientX - rect.left - minimapOffX) / minimapScale;
        const gy = (e.clientY - rect.top - minimapOffY) / minimapScale;
        const vw = vp.clientWidth || 800;
        const vh = vp.clientHeight || 500;
        panX = vw / 2 - gx * zoom;
        panY = vh / 2 - gy * zoom;
        applyTransform();
      };
      mmSvg.addEventListener('mousedown', (e) => {
        e.stopPropagation();
        mmDragging = true;
        panFromMinimap(e);
      });
      window.addEventListener('mousemove', (e) => {
        if (mmDragging) panFromMinimap(e);
      });
      window.addEventListener('mouseup', () => { mmDragging = false; });
    }

    fitTopology(true);

    // 3. 0ms Hover Lineage Tracer & What-If Blast-Radius Simulator.
    let lineage = {};
    try { lineage = JSON.parse(vp.dataset.lineage || '{}'); } catch { lineage = {}; }
    const inspector = document.getElementById('topology-inspector');
    const defaultInspectorNodes = inspector ? Array.from(inspector.childNodes).map((n) => n.cloneNode(true)) : [];
    const nodeById = new Map();
    const origNodeStroke = new Map();
    const origNodeWidth = new Map();
    nodeEls.forEach((g) => {
      const id = g.dataset.nodeId;
      nodeById.set(id, g);
      const rect = g.querySelector('[data-node-rect]');
      if (rect) {
        origNodeStroke.set(id, rect.getAttribute('stroke') || '');
        origNodeWidth.set(id, rect.getAttribute('stroke-width') || '1.25');
      }
    });
    const origEdge = edgeEls.map((p) => ({
      el: p,
      from: p.dataset.edgeFrom,
      to: p.dataset.edgeTo,
      stroke: p.getAttribute('stroke') || '#64748b',
      width: p.getAttribute('stroke-width') || '1.5',
      opacity: p.getAttribute('stroke-opacity') || '0.55',
    }));

    let activeHoverId = '';
    const bfs = (start, field) => {
      const visited = new Set();
      const q = [start];
      while (q.length > 0) {
        const cur = q.shift();
        const meta = lineage[cur];
        if (!meta || !meta[field]) continue;
        for (const nxt of meta[field]) {
          if (!visited.has(nxt)) {
            visited.add(nxt);
            q.push(nxt);
          }
        }
      }
      return visited;
    };

    const clearLineageHighlight = () => {
      if (!activeHoverId) return;
      activeHoverId = '';
      nodeEls.forEach((g) => {
        g.style.opacity = '';
        const id = g.dataset.nodeId;
        const rect = g.querySelector('[data-node-rect]');
        if (rect) {
          rect.setAttribute('stroke', origNodeStroke.get(id) || '');
          rect.setAttribute('stroke-width', origNodeWidth.get(id) || '1.25');
        }
      });
      origEdge.forEach((e) => {
        e.el.setAttribute('stroke', e.stroke);
        e.el.setAttribute('stroke-width', e.width);
        e.el.setAttribute('stroke-opacity', e.opacity);
      });
      if (inspector) {
        inspector.replaceChildren(...defaultInspectorNodes.map((n) => n.cloneNode(true)));
      }
    };

    const highlightLineage = (id) => {
      if (activeHoverId === id) return;
      activeHoverId = id;
      const meta = lineage[id];
      if (!meta) return;
      const ups = bfs(id, 'u');
      const downs = bfs(id, 'd');
      const downColor = meta.s === 'Failed' ? '#ef4444' : '#f59e0b';

      nodeEls.forEach((g) => {
        const nid = g.dataset.nodeId;
        const rect = g.querySelector('[data-node-rect]');
        if (nid === id) {
          g.style.opacity = '1';
          if (rect) { rect.setAttribute('stroke', '#6366f1'); rect.setAttribute('stroke-width', '2.75'); }
        } else if (ups.has(nid)) {
          g.style.opacity = '1';
          if (rect) { rect.setAttribute('stroke', '#6366f1'); rect.setAttribute('stroke-width', '2.25'); }
        } else if (downs.has(nid)) {
          g.style.opacity = '1';
          if (rect) { rect.setAttribute('stroke', downColor); rect.setAttribute('stroke-width', '2.25'); }
        } else {
          g.style.opacity = '0.16';
          if (rect) {
            rect.setAttribute('stroke', origNodeStroke.get(nid) || '');
            rect.setAttribute('stroke-width', origNodeWidth.get(nid) || '1.25');
          }
        }
      });

      origEdge.forEach((e) => {
        const isUpEdge = (ups.has(e.from) || e.from === id) && (ups.has(e.to) || e.to === id) && (e.to === id || ups.has(e.to));
        const isDownEdge = (downs.has(e.from) || e.from === id) && downs.has(e.to);
        if (isDownEdge) {
          e.el.setAttribute('stroke', downColor);
          e.el.setAttribute('stroke-width', '2.5');
          e.el.setAttribute('stroke-opacity', '0.95');
        } else if (isUpEdge) {
          e.el.setAttribute('stroke', '#6366f1');
          e.el.setAttribute('stroke-width', '2.5');
          e.el.setAttribute('stroke-opacity', '0.95');
        } else {
          e.el.setAttribute('stroke', e.stroke);
          e.el.setAttribute('stroke-width', e.width);
          e.el.setAttribute('stroke-opacity', '0.1');
        }
      });

      if (inspector) {
        const title = document.createElement('span');
        title.className = 'font-semibold text-slate-900 dark:text-slate-100';
        title.textContent = `${meta.k} ${meta.l}`;
        const upSpan = document.createElement('span');
        upSpan.className = 'ml-2 text-indigo-600 dark:text-indigo-400';
        upSpan.textContent = `← ${meta.un} upstream`;
        const impactSpan = document.createElement('span');
        impactSpan.className = meta.dn > 0
          ? 'ml-2 font-semibold text-amber-700 dark:text-amber-400'
          : 'ml-2 text-slate-400';
        impactSpan.textContent = meta.dn > 0
          ? `· Impact if broken: ${meta.dn} downstream`
          : '· Leaf (0 downstream)';
        inspector.replaceChildren(title, upSpan, impactSpan);
      }
    };

    vp.addEventListener('mouseover', (e) => {
      if (dragging) return;
      const node = e.target.closest('[data-node-id]');
      if (node) highlightLineage(node.dataset.nodeId);
      else clearLineageHighlight();
    });
    vp.addEventListener('mouseleave', clearLineageHighlight);

    // 4. Smooth GPU pan/zoom + click delegation.
    vp.addEventListener('wheel', (e) => {
      e.preventDefault();
      const rect = vp.getBoundingClientRect();
      const mx = e.clientX - rect.left;
      const my = e.clientY - rect.top;
      const prev = zoom;
      zoom = Math.min(2.5, Math.max(0.1, zoom * (e.deltaY < 0 ? 1.15 : 0.87)));
      panX = mx - ((mx - panX) / prev) * zoom;
      panY = my - ((my - panY) / prev) * zoom;
      applyTransform();
    }, { passive: false });
    vp.addEventListener('mousedown', (e) => {
      if (e.target.closest('#topology-minimap')) return;
      dragging = true;
      moved = false;
      downX = e.clientX;
      downY = e.clientY;
      dragStartX = e.clientX - panX;
      dragStartY = e.clientY - panY;
    });
    window.addEventListener('mousemove', (e) => {
      if (!dragging) return;
      if (Math.abs(e.clientX - downX) > 4 || Math.abs(e.clientY - downY) > 4) moved = true;
      panX = e.clientX - dragStartX;
      panY = e.clientY - dragStartY;
      applyTransform();
    });
    window.addEventListener('mouseup', () => { dragging = false; });
    vp.addEventListener('click', (e) => {
      if (moved) return;
      const focusEl = e.target.closest('[data-focus-url]');
      if (focusEl) {
        e.stopPropagation();
        window.location.href = focusEl.dataset.focusUrl;
        return;
      }
      const node = e.target.closest('[data-node-url]');
      if (node && window.htmx) {
        window.htmx.ajax('GET', node.dataset.nodeUrl, { target: '#drawer', swap: 'innerHTML' });
      }
    });
  };

  // --- Global Click Delegation ---
  // Where the last press began: a drag that starts inside the dialog
  // (selecting a digest to copy) and ends on the backdrop is not a backdrop click.
  let pressedOn = null;
  document.addEventListener('mousedown', (e) => { pressedOn = e.target; }, true);
  document.addEventListener('click', (e) => {
    if (e.target.closest('[data-nav-toggle]')) toggleNav();
    if (e.target.closest('[data-shortcuts]')) showShortcuts();
    const account = document.querySelector('#topbar details[open]');
    if (account && !account.contains(e.target)) account.open = false;
    const starBtn = e.target.closest('[data-star]');
    if (starBtn) {
      toggleStar(starBtn.dataset.star, starBtn.dataset.starLabel);
      return;
    }
    if (e.target.closest('[data-close-drawer]')) closeDrawer();
    if (e.target.closest('[data-close-modal]')) closeModal();
    // A click on the dimmed backdrop, outside the dialog, closes it.
    if (e.target.matches?.('[data-modal-backdrop]') && pressedOn === e.target) closeModal();
    if (e.target.closest('[data-theme-toggle]')) toggleTheme();
    if (e.target.closest('[data-open-cmdk]')) openCmdk();
    if (e.target === cmdk()) closeCmdk();
    if (e.target.closest('[data-expand-drawer]')) {
      const aside = document.getElementById('drawer-aside');
      if (aside) {
        aside.classList.toggle('max-w-2xl');
        aside.classList.toggle('max-w-5xl');
      }
    }
    const copyBtn = e.target.closest('[data-copy]');
    if (copyBtn) {
      navigator.clipboard?.writeText(copyBtn.dataset.copy).then(() => {
        const orig = copyBtn.textContent;
        copyBtn.textContent = 'Copied!';
        setTimeout(() => { copyBtn.textContent = orig; }, 1400);
      });
    }
    const bulkBtn = e.target.closest('[data-bulk-action]');
    if (bulkBtn) runBulkAction(bulkBtn.dataset.bulkAction);
    if (e.target.closest('[data-bulk-clear]')) {
      document.querySelectorAll('[data-bulk-item]:checked').forEach((el) => { el.checked = false; });
      syncBulkBar();
    }
    const zoomBtn = e.target.closest('[data-zoom]');
    if (zoomBtn) {
      const mode = zoomBtn.dataset.zoom;
      if (mode === 'in') {
        zoom = Math.min(2.5, zoom * 1.25);
        applyTransform();
      } else if (mode === 'out') {
        zoom = Math.max(0.1, zoom / 1.25);
        applyTransform();
      } else if (mode === 'actual') {
        zoom = 1; panX = 20; panY = 20;
        applyTransform();
      } else {
        fitTopology(false);
      }
    }
    const row = e.target.closest('tr[data-inspect]');
    if (row && !e.target.closest('[data-no-row-open]')) {
      const u = new URL(location.href);
      u.searchParams.set('inspect', row.dataset.inspect);
      history.replaceState(null, '', u.pathname + u.search);
    }
    e.target.closest('[data-toast]')?.remove();
  });

  // htmx listens for clicks on the <tr> itself, before they bubble to the
  // document, so controls inside a row (checkboxes, the watchlist star) cancel
  // the row's drawer request here instead.
  document.addEventListener('htmx:confirm', (e) => {
    const trig = e.detail.triggeringEvent;
    if (trig?.target instanceof Element && trig.target.closest('[data-no-row-open]') && e.detail.elt.matches('tr[data-inspect]')) {
      e.preventDefault();
    }
  });

  document.addEventListener('change', (e) => {
    if (e.target.matches('[data-bulk-item]')) syncBulkBar();
    // Auto-submitting filters (inline onchange handlers are blocked by the CSP).
    if (e.target.matches('[data-autosubmit]')) e.target.form?.requestSubmit();
  });

  document.addEventListener('input', (e) => {
    if (e.target.id === 'cmdk-input') {
      clearTimeout(cmdkTimer);
      pendingCmdk();
      cmdkTimer = setTimeout(() => loadCmdk(e.target.value), 120);
    }
  });

  document.addEventListener('keydown', (e) => {
    if (!(e.target instanceof Element)) return;
    if (shortcuts?.open || review?.open) return;
    if (e.key === 'Escape' && document.body.classList.contains('nav-open')) {
      hideNav();
      return;
    }
    if (e.key === 'Tab' && e.target.id === 'cmdk-input') {
      e.preventDefault();
      return;
    }
    if (e.target.id === 'cmdk-input' && ['ArrowDown', 'ArrowUp', 'Enter'].includes(e.key)) {
      e.preventDefault();
      if (e.key === 'Enter') {
        cmdkResults()?.querySelectorAll('[data-cmdk-item]')[cmdkActive]?.click();
      } else {
        setCmdkActive(cmdkActive + (e.key === 'ArrowDown' ? 1 : -1));
      }
      return;
    }
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
      e.preventDefault();
      if (cmdk()?.classList.contains('hidden')) openCmdk();
      else closeCmdk();
      return;
    }
    if (e.key === 'Escape') {
      if (cmdk() && !cmdk().classList.contains('hidden')) closeCmdk();
      else if (document.getElementById('modal')?.childElementCount) closeModal();
      else if (document.querySelector('#topbar details[open]')) document.querySelector('#topbar details').open = false;
      else closeDrawer();
    } else if (!e.target.closest('input, select, textarea') && !e.metaKey && !e.ctrlKey && !e.altKey) {
      if (e.key === '?') {
        e.preventDefault();
        showShortcuts();
      } else if (e.key === '/') {
        const q = document.querySelector('[data-topology-stack-filter]') || document.getElementById('q');
        e.preventDefault();
        hideNav();
        if (q) q.focus();
        else openCmdk();
      } else if (document.getElementById('topology-viewport')) {
        if (e.key === '+' || e.key === '=') {
          e.preventDefault();
          zoom = Math.min(2.5, zoom * 1.25);
          applyTransform();
        } else if (e.key === '-') {
          e.preventDefault();
          zoom = Math.max(0.1, zoom / 1.25);
          applyTransform();
        } else if (e.key === '0') {
          e.preventDefault();
          fitTopology(false);
        } else if (e.key === '1') {
          e.preventDefault();
          zoom = 1; panX = 20; panY = 20;
          applyTransform();
        }
      } else if (e.key === 'Enter' && e.target.matches('tr[hx-get]')) {
        e.target.click();
      }
    } else if (e.key === 'Enter' && e.target.matches('tr[hx-get]')) {
      e.target.click();
    }
  });

  // Swap 404 responses into the drawer, refusals (401, 403), and action errors.
  document.addEventListener('htmx:beforeSwap', (e) => {
    const { xhr, target, requestConfig } = e.detail;
    if (([401, 403, 404].includes(xhr.status) && target.closest('#drawer')) || requestConfig?.elt?.closest('[data-action], [hx-post]')) {
      e.detail.shouldSwap = true;
      e.detail.isError = false;
    }
  });

  // The release timeline marks the app its inspector shows.
  const syncTimeline = () => {
    const lane = document.getElementById('release-inspector')?.dataset.lane;
    document.querySelectorAll('[data-tl-app]').forEach((el) => el.toggleAttribute('data-selected', el.dataset.tlApp === lane));
  };
  syncTimeline();
  document.addEventListener('htmx:oobAfterSwap', syncTimeline);
  // Snapshot only editable fields for the duration of this swap. A new
  // request for the same app must never inherit an earlier decision.
  const editableFields = (root) => {
    const fields = new Map();
    for (const form of root.querySelectorAll('form[data-draft]')) {
      const card = form.closest('[data-request]')?.dataset;
      for (const input of form.querySelectorAll('input[type=text], select')) {
        const key = [form.dataset.draft, card?.request, card?.digest, input.name];
        fields.set(JSON.stringify(key), input);
      }
    }
    return fields;
  };
  const snapshots = new WeakMap();
  document.addEventListener('htmx:beforeSwap', e => {
    const { target, xhr, shouldSwap } = e.detail;
    if (!shouldSwap || !target.matches('[data-poll-visible]')) return;
    // A response may already have been in flight when review opened.
    if (review?.open) {
      e.preventDefault();
      return;
    }
    snapshots.set(xhr, { fields: editableFields(target), focus: document.activeElement });
  });
  document.addEventListener('htmx:afterSwap', e => {
    const { target, xhr } = e.detail;
    const snapshot = snapshots.get(xhr);
    if (!snapshot) return;
    snapshots.delete(xhr);
    const current = editableFields(target);
    for (const [key, prior] of snapshot.fields) {
      const input = current.get(key);
      if (!input) {
        if (prior.value && prior.closest('[data-request]')) {
          const notice = document.createElement('p');
          notice.className = 'card p-4 text-sm';
          notice.role = 'alert';
          notice.textContent = 'The request changed. Your draft was not submitted. Review the new request before deciding.';
          document.getElementById('toasts')?.append(notice);
          setTimeout(() => notice.remove(), 10000);
        }
        continue;
      }
      input.value = prior.value;
      if (snapshot.focus === prior) {
        input.focus({ preventScroll: true });
        if (prior.type === 'text') input.setSelectionRange(prior.selectionStart, prior.selectionEnd);
      }
    }
  });

  // The timeline's refresh brings the inspector with it: keep it on the
  // app someone picked.
  document.addEventListener('htmx:configRequest', (e) => {
    const lane = document.getElementById('release-inspector')?.dataset.lane;
    if (e.detail.elt.id === 'promotions-live' && lane) e.detail.parameters.lane = lane;
  });

  document.addEventListener('htmx:afterSwap', e => {
    if (e.detail.target?.id?.startsWith('rows-') && selectedRows.size) {
      document.querySelectorAll('[data-bulk-item]').forEach(el => { el.checked = selectedRows.has(el.value); });
    }
    renderWatchlist();
    syncBulkBar();
    syncTimeline();
  });

  // Toasts disappear on their own; errors stay longer.
  document.addEventListener('htmx:oobAfterSwap', () => {
    document.querySelectorAll('[data-toast]:not([data-expires])').forEach((el) => {
      el.dataset.expires = 'true';
      setTimeout(() => el.remove(), el.getAttribute('role') === 'alert' ? 12000 : 5000);
    });
  });

  // Keep relative times current between server updates.
  const ago = (ms) => {
    const s = Math.max(0, Math.floor(ms / 1000));
    if (s < 60) return s + 's';
    if (s < 3600) return Math.floor(s / 60) + 'm';
    if (s < 48 * 3600) return Math.floor(s / 3600) + 'h';
    return Math.floor(s / 86400) + 'd';
  };
  setInterval(() => {
    const now = Date.now();
    document.querySelectorAll('time[datetime]').forEach((el) => {
      const t = Date.parse(el.getAttribute('datetime'));
      if (!Number.isNaN(t)) el.textContent = ago(now - t);
    });
  }, 15000);

  // Realtime 1-second soak ticker for active promotion/freeze-gate soak bars.
  const fmtSoak = (sec) => {
    sec = Math.max(0, Math.round(sec));
    if (sec >= 48 * 3600) return Math.floor(sec / 86400) + 'd';
    if (sec >= 3600) {
      const h = Math.floor(sec / 3600);
      const m = Math.floor((sec % 3600) / 60);
      return m ? `${h}h${m}m` : `${h}h`;
    }
    if (sec >= 60) {
      const m = Math.floor(sec / 60);
      const s = sec % 60;
      return s ? `${m}m${s}s` : `${m}m`;
    }
    return `${sec}s`;
  };
  setInterval(() => {
    if (document.hidden) return;
    const now = Date.now();
    document.querySelectorAll('[data-soak-elapsed][data-soak-total]').forEach((el) => {
      const base = parseInt(el.dataset.soakElapsed, 10);
      const total = parseInt(el.dataset.soakTotal, 10);
      if (Number.isNaN(base) || Number.isNaN(total) || total <= 0) return;
      if (!el.dataset.soakStamp) el.dataset.soakStamp = String(now);
      const delta = Math.floor((now - parseInt(el.dataset.soakStamp, 10)) / 1000);
      const cur = Math.min(total, base + Math.max(0, delta));
      const pct = Math.min(100, Math.floor((cur * 100) / total));
      const rect = el.querySelector('svg rect');
      if (rect) rect.setAttribute('width', String(pct));
      const svg = el.querySelector('svg');
      if (svg) svg.setAttribute('aria-label', `${pct}%`);
      const lbl = el.querySelector('[data-soak-label]');
      if (lbl) lbl.textContent = `${fmtSoak(cur)} of ${fmtSoak(total)}`;
    });
  }, 1000);

  // Live indicator.
  let disconnected = false;
  const setLive = (state, label) => {
    const el = document.getElementById('live');
    if (!el) return;
    el.dataset.live = state;
    const lbl = el.querySelector('[data-label]');
    if (lbl) lbl.textContent = label;
  };
  // An open SSE connection alone is not evidence of a fresh view.
  document.addEventListener('htmx:afterRequest', e => {
    const { elt, successful } = e.detail;
    if (elt.hasAttribute('data-poll-visible') && !disconnected) {
      setLive(successful ? 'open' : 'closed', successful ? 'Live' : 'Refresh failed');
    }
  });
  document.addEventListener('htmx:sseOpen', () => {
    setLive('open', 'Live');
    if (disconnected) {
      document.querySelectorAll('[data-poll-visible]').forEach(panel => htmx.trigger(panel, 'visible:refresh'));
      disconnected = false;
    }
  });
  document.addEventListener('htmx:sseError', () => {
    setLive('closed', 'Reconnecting…');
    disconnected = true;
  });

  document.addEventListener('DOMContentLoaded', () => {
    renderWatchlist();
    initTopology();
    const autoInspect = document.body.dataset.autoInspect;
    if (autoInspect && window.htmx) {
      htmx.ajax('GET', autoInspect, { target: '#drawer', swap: 'innerHTML' });
    }
  });
})();
