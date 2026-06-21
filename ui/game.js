// Ring of the Middle Earth — map-centric client.
// Vanilla JS + SSE per spec §37. ui-config.js must be loaded before this file.

(() => {
  const API = '/api';
  const SVG_NS = 'http://www.w3.org/2000/svg';

  // ---------- elements ----------
  const el = {
    playerSelect:    document.getElementById('playerSelect'),
    turnBadge:       document.getElementById('turnBadge'),
    turnCountdown:   document.getElementById('turnCountdown'),
    sseStatus:       document.getElementById('sseStatus'),
    startGameBtn:    document.getElementById('startGameBtn'),
    endTurnBtn:      document.getElementById('endTurnBtn'),
    mapHost:         document.getElementById('mapHost'),
    mapPane:         document.querySelector('.map-pane'),
    mapTooltip:      document.getElementById('mapTooltip'),
    targetPrompt:    document.getElementById('targetPrompt'),
    targetPromptText:document.getElementById('targetPromptText'),
    targetPromptDone:document.getElementById('targetPromptDone'),
    targetPromptCancel:document.getElementById('targetPromptCancel'),
    gameOverlay:     document.getElementById('gameOverlay'),
    popover:         document.getElementById('regionPopover'),
    popRegionTitle:  document.getElementById('popRegionTitle'),
    popRegionMeta:   document.getElementById('popRegionMeta'),
    popUnitsList:    document.getElementById('popUnitsList'),
    popOrderSection: document.getElementById('popOrderSection'),
    popCloseBtn:     document.getElementById('popCloseBtn'),
    selectedUnitCard:document.getElementById('selectedUnitCard'),
    actionCards:     document.getElementById('actionCards'),
    orderInstruction:document.getElementById('orderInstruction'),
    paramDisplay:    document.getElementById('paramDisplay'),
    orderSummary:    document.getElementById('orderSummary'),
    submitOrderBtn:  document.getElementById('submitOrderBtn'),
    cancelOrderBtn:  document.getElementById('cancelOrderBtn'),
    orderHint:       document.getElementById('orderHint'),
    routesBtn:       document.getElementById('routesBtn'),
    interceptBtn:    document.getElementById('interceptBtn'),
    analysisOutput:  document.getElementById('analysisOutput'),
    eventsList:      document.getElementById('eventsList'),
    autoScroll:      document.getElementById('autoScroll'),
    clearEventsBtn:  document.getElementById('clearEventsBtn'),
  };

  // ---------- state ----------
  const state = {
    player: 'LIGHT',
    cache: null,
    selectedRegion: null,
    selectedUnit: null,
    selectedOrderType: '',
    paramCollector: {},   // { pathIds: [...], pathId, targetRegion }
    availableOrderTypes: [],
    popoverHiddenForTarget: false,
    sse: null,
    mapReady: false,
    gameStarted: false,
    currentTurn: null,
    // Highest turn this browser has rendered. nginx round-robins /game/state
    // across the 3 interchangeable Go instances (spec §26 — any instance can
    // serve any request), and their caches are only eventually consistent: a
    // follower that hasn't yet consumed the latest UnitSnapshot answers with an
    // older turn, briefly snapping units back to their start regions. We keep
    // round-robin (it demonstrates the stateless tier) and instead reject any
    // state whose turn regressed, so the view only ever moves forward.
    maxTurnSeen: -1,
    turnStartedAt: 0, // local timestamp (ms) when currentTurn was first observed
    lastDetection: null, // { region, turn } — Dark player's intelligence marker
    gameOverShown: false, // overlay shown once per game; reset on a new game
    shownRoute: null,     // { unitId, paths[] } — selected unit's route on map (sticky vs round-robin)
    orderedThisTurn: {},  // unitId -> true; one order per unit per turn (mirrors backend Rule 8)
    pendingRoutes: {},    // unitId -> paths[] just assigned this turn (cache only reflects it after end-turn)
  };
  window.__rome = state; // debug

  document.body.classList.add('side-LIGHT');

  // ---------- API ----------
  function api(path, opts = {}) {
    // Tum UI istekleri /api uzerinden nginx'e gider; nginx de istegi
    // aktif Go instance'larindan birine dagitir.
    return fetch(API + path, {
      headers: { 'Content-Type': 'application/json' },
      ...opts,
    }).then(async r => {
      const text = await r.text();
      if (!r.ok) throw new Error(`${r.status}: ${text || r.statusText}`);
      try { return JSON.parse(text); } catch { return text; }
    });
  }

  // ---------- Map load ----------
  function loadMap() {
    // SVG harita HTML icine gomulur; boylece bolge ve yol elemanlarina
    // dogrudan event listener ve CSS class ekleyebiliriz.
    return fetch('map.svg').then(r => r.text()).then(svgText => {
      el.mapHost.innerHTML = svgText;
      state.mapReady = true;
      wireMapHandlers();
    }).catch(err => {
      el.mapHost.innerHTML = `<div class="map-loading">Harita yüklenemedi: ${err.message}</div>`;
    });
  }

  function wireMapHandlers() {
    // Haritadaki data-region-id ve data-path-id alanlari, UI state ile
    // backend config id'lerini birbirine baglayan ana koprudur.
    document.querySelectorAll('.region-node').forEach(node => {
      const id = node.dataset.regionId;
      node.addEventListener('click', (e) => { e.stopPropagation(); onRegionClick(id); });
      node.addEventListener('mousemove', (e) => showTooltipFor('region', id, e));
      node.addEventListener('mouseleave', hideTooltip);
    });
    document.querySelectorAll('.map-path').forEach(line => {
      const id = line.dataset.pathId;
      line.addEventListener('click', (e) => { e.stopPropagation(); onPathClick(id); });
      line.addEventListener('mousemove', (e) => showTooltipFor('path', id, e));
      line.addEventListener('mouseleave', hideTooltip);
    });
  }

  // ---------- Tooltip ----------
  function showTooltipFor(kind, id, evt) {
    const rect = el.mapHost.getBoundingClientRect();
    const x = evt.clientX - rect.left + 12;
    const y = evt.clientY - rect.top + 12;
    let text = '';
    if (kind === 'region') {
      const r = state.cache?.Regions?.[id];
      const name = REGION_DISPLAY_NAME[id] || id;
      if (!r) {
        text = name;
      } else {
        text = `${name}\nArazi: ${TERRAIN_LABEL[r.Terrain] || r.Terrain || '?'}\nKontrol: ${SIDE_LABEL[r.Control] || r.Control || '?'}\nTehdit: ${r.ThreatLevel ?? 0}${r.Fortified ? '\nGüçlendirilmiş' : ''}`;
      }
    } else {
      const line = document.querySelector(`[data-path-id="${id}"]`);
      const cost = line?.dataset.cost;
      const p = state.cache?.Paths?.[id];
      text = `${pathLabel(id)}\nMaliyet: ${cost}${p ? `\nDurum: ${PATH_STATUS_LABEL[p.Status] || p.Status}\nGözetim: ${p.SurveillanceLevel ?? 0}` : ''}`;
    }
    el.mapTooltip.textContent = text;
    el.mapTooltip.style.left = x + 'px';
    el.mapTooltip.style.top  = y + 'px';
    el.mapTooltip.classList.remove('hidden');
  }
  function hideTooltip() { el.mapTooltip.classList.add('hidden'); }

  // ---------- SSE ----------
  function connectSSE() {
    // Oyuncu tarafi degistiginde eski SSE kapatilir; yeni baglanti sadece
    // o tarafin gormesine izin verilen event akisini alir.
    if (state.sse) { state.sse.close(); state.sse = null; }
    el.sseStatus.textContent = 'SSE: connecting…';
    const sse = new EventSource(`/events?playerId=${state.player}`);
    state.sse = sse;
    sse.onopen  = () => { el.sseStatus.textContent = 'SSE: connected'; };
    sse.onerror = () => {
      el.sseStatus.textContent = 'SSE: error — reconnecting…';
      sse.close();
      setTimeout(() => { if (state.sse === sse) connectSSE(); }, 3000);
    };
    sse.onmessage = (msg) => {
      try {
        const evt = JSON.parse(msg.data);
        appendEvent(evt);
        handleSpecialEvent(evt);
        refreshState();
      } catch (e) { console.error('bad SSE payload', e, msg.data); }
    };
  }

  function appendEvent(evt) {
    // Canli event listesi sunum/debug icindir; oyun durumu her eventten sonra
    // yine /game/state ile tazelenerek otorite backend'de tutulur.
    const li = document.createElement('li');
    const topic = evt.topic || '?';
    li.className = topicCssClass(topic);
    const ts = new Date().toLocaleTimeString();
    li.innerHTML =
      `<span class="timestamp">${ts}</span>` +
      `<span class="topic">${escapeHTML(topic)}</span>` +
      `<span class="payload">${escapeHTML(JSON.stringify(evt.value))}</span>`;
    el.eventsList.appendChild(li);
    while (el.eventsList.children.length > 500) {
      el.eventsList.removeChild(el.eventsList.firstChild);
    }
    if (el.autoScroll.checked) li.scrollIntoView({ block: 'end' });
  }
  function topicCssClass(t) {
    if (t.includes('broadcast'))      return 'event-broadcast';
    if (t.includes('ring.position'))  return 'event-ring';
    if (t.includes('ring.detection')) return 'event-detection';
    return '';
  }
  function escapeHTML(s) {
    return String(s).replace(/[&<>"']/g, c =>
      ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  }

  function regionLabel(regionId) {
    return REGION_DISPLAY_NAME[regionId] || regionId || '-';
  }

  function pathLabel(pathId) {
    const info = pathInfo(pathId);
    if (!info) return pathId || '-';
    return `${regionLabel(info.from)} > ${regionLabel(info.to)}`;
  }

  function unitDisplayName(unit, fallbackId) {
    return unit?.Config?.Name || fallbackId || '-';
  }

  // "güç X/Y" (current/max), highlighted when the unit has taken damage.
  function strengthHTML(u) {
    const cur = u.CurrentStrength ?? '?';
    const max = u.Config?.Strength ?? '?';
    const damaged = typeof u.CurrentStrength === 'number' &&
                    typeof u.Config?.Strength === 'number' &&
                    u.CurrentStrength < u.Config.Strength;
    return `güç <span class="strength${damaged ? ' damaged' : ''}">${cur}/${max}</span>`;
  }

  function handleSpecialEvent(evt) {
    // Bazi eventler sadece loglanmaz, haritada anlik isaret de uretir:
    // hareketler bolgeyi parlatir, tespitler Dark tarafinda iz birakir.
    const topic = evt.topic || '';
    const v = evt.value || {};
    // GameOver is the only broadcast record carrying a "winner" field
    // (the Avro schema has no eventType/type), so detect it by that.
    if (topic.includes('broadcast') && v.winner) {
      showGameOver(v);
    }
    if (topic.includes('ring.detection') && state.player === 'DARK') {
      const region = v.detectedRegion || v.regionId;
      const detTurn = v.turn ?? state.currentTurn ?? '?';
      if (region) {
        flashDetection(region);
        state.lastDetection = { region, turn: detTurn };
        paintLastDetection();
      }
    }
    // UnitMoved is the only events.unit record with both from + to.
    if (topic.includes('events.unit') && v.from && v.to) {
      flashRegion(v.to);
    }
  }

  function flashRegion(regionId) {
    const node = document.querySelector(`[data-region-id="${regionId}"]`);
    if (!node) return;
    node.classList.add('flash');
    setTimeout(() => node.classList.remove('flash'), 600);
  }

  // Draws `level` amber pips in a short row beside the path midpoint — a quick
  // read of how heavily a path is surveilled (Dark Side "eyes").
  function paintSurvPips(line, level) {
    const x1 = +line.getAttribute('x1'), y1 = +line.getAttribute('y1');
    const x2 = +line.getAttribute('x2'), y2 = +line.getAttribute('y2');
    if ([x1, y1, x2, y2].some(Number.isNaN)) return; // non-<line> path: skip
    const mx = (x1 + x2) / 2, my = (y1 + y2) / 2;
    const dx = x2 - x1, dy = y2 - y1;
    const len = Math.hypot(dx, dy) || 1;
    const ux = dx / len, uy = dy / len;   // along the line
    const nx = -dy / len, ny = dx / len;  // perpendicular (offset off the line)
    const parent = line.parentNode;
    const spacing = 7;
    const start = -((level - 1) * spacing) / 2;
    for (let i = 0; i < level; i++) {
      const off = start + i * spacing;
      const cx = mx + ux * off + nx * 12;
      const cy = my + uy * off + ny * 12;
      const pip = document.createElementNS(SVG_NS, 'circle');
      pip.setAttribute('class', 'surv-pip');
      pip.setAttribute('cx', cx);
      pip.setAttribute('cy', cy);
      pip.setAttribute('r', 3.2);
      pip.setAttribute('fill', SURV_PIP_COLOR);
      pip.setAttribute('stroke', '#1b1b1b');
      pip.setAttribute('stroke-width', '0.6');
      pip.setAttribute('pointer-events', 'none'); // never block path clicks
      parent.appendChild(pip);
    }
  }
  // Persistent Dark-side intelligence marker — last region where RB was
  // detected. Stays until a new detection arrives. LIGHT player never sees it.
  function paintLastDetection() {
    document.querySelectorAll('.last-detect-marker, .last-detect-label').forEach(n => n.remove());
    if (state.player !== 'DARK' || !state.lastDetection || !state.lastDetection.region) return;
    const node = document.querySelector(`[data-region-id="${state.lastDetection.region}"]`);
    if (!node) return;

    const ring = document.createElementNS(SVG_NS, 'circle');
    ring.setAttribute('class', 'last-detect-marker');
    ring.setAttribute('r', 34);
    ring.setAttribute('fill', 'none');
    ring.setAttribute('stroke', '#ff3344');
    ring.setAttribute('stroke-width', 3);
    ring.setAttribute('stroke-dasharray', '4 4');
    node.insertBefore(ring, node.firstChild);

    const label = document.createElementNS(SVG_NS, 'text');
    label.setAttribute('class', 'last-detect-label');
    label.setAttribute('y', -40);
    label.setAttribute('text-anchor', 'middle');
    label.setAttribute('fill', '#ff8888');
    label.setAttribute('font-size', '11');
    label.setAttribute('font-weight', '700');
    label.textContent = `Tur ${state.lastDetection.turn}`;
    node.appendChild(label);
  }

  function flashDetection(regionId) {
    const node = document.querySelector(`[data-region-id="${regionId}"]`);
    if (!node) return;
    const m = document.createElementNS(SVG_NS, 'circle');
    m.setAttribute('class', 'detect-marker');
    m.setAttribute('r', 25);
    m.setAttribute('fill', 'none');
    m.setAttribute('stroke', '#ff3344');
    m.setAttribute('stroke-width', 3);
    node.appendChild(m);
    setTimeout(() => m.remove(), 5000);
  }

  function showGameOver(v) {
    // Shown once per game: respect the user closing it, and don't re-pop from
    // the periodic /game/state refresh (which also carries the result).
    if (state.gameOverShown || document.querySelector('.gameover-modal')) return;
    state.gameOverShown = true;
    const modal = document.createElement('div');
    modal.className = 'gameover-modal';
    modal.innerHTML = `
      <div class="card">
        <h2>GAME OVER</h2>
        <p>Kazanan: <strong>${escapeHTML(String(v.winner || '?'))}</strong></p>
        <p>${escapeHTML(String(v.cause || ''))}</p>
        <button class="small" id="closeGoBtn">kapat</button>
      </div>`;
    el.mapHost.parentElement.appendChild(modal);
    modal.querySelector('#closeGoBtn').onclick = () => modal.remove();
  }

  // ---------- State refresh + paint ----------
  function refreshState() {
    // Periyodik ve event-sonrasi tazeleme ayni noktadan gecsin; UI boylece
    // SSE kacirsa bile son cache goruntusune geri senkron olur.
    return api(`/game/state?playerId=${state.player}`)
      .then(s => {
        // Drop stale answers from a follower instance that hasn't caught up
        // yet (spec §26 eventual consistency). Without this the unit visibly
        // jumps back to its start region between two round-robined polls.
        const incomingTurn = (s && typeof s.Turn === 'number') ? s.Turn : null;
        // A new game resets the server turn to 0. Accept that regression and
        // re-arm the monotonic guard + overlay, so a Start Game on EITHER side
        // refreshes the other browser automatically (no manual reload needed).
        if (incomingTurn === 0 && state.maxTurnSeen > 0) {
          state.maxTurnSeen = -1;
          state.gameOverShown = false;
          state.pendingRoutes = {}; // new game → forget last game's routes
        }
        if (incomingTurn !== null && incomingTurn < state.maxTurnSeen) return;
        if (incomingTurn !== null) state.maxTurnSeen = incomingTurn;
        state.cache = s;
        // Restore the Dark intelligence marker from authoritative state so it
        // survives a dropped detection SSE event. The live event still updates
        // it instantly via handleSpecialEvent; here we only fill gaps and never
        // move it backwards in time. paintCache() (below) repaints the marker.
        if (state.player === 'DARK' && s && s.DarkView) {
          const region = s.DarkView.LastDetectedRegion;
          const dt = Number(s.DarkView.LastDetectedTurn) || 0;
          // Reject a detection newer than the current game turn — that's a stale
          // marker from a previous game served by a lagging instance.
          const stale = incomingTurn !== null && dt > incomingTurn;
          if (region && !stale) {
            if (!state.lastDetection || dt >= (state.lastDetection.turn || 0)) {
              state.lastDetection = { region, turn: dt };
            }
          } else {
            // No detection this game (or server cleared it) → drop the marker.
            state.lastDetection = null;
          }
        }
        // Game-over is authoritative in the cache too — show it even if the
        // live GameOver SSE event was dropped. Cleared server-side on a new
        // game (turn resets to 0), which re-arms the overlay here.
        if (s && s.Winner) {
          showGameOver({ winner: s.Winner, cause: s.WinCause });
        } else if (s && !s.Winner) {
          state.gameOverShown = false;
        }
        if (s && (s.Turn || Object.keys(s.Units || {}).length > 0)) {
          state.gameStarted = true;
          el.gameOverlay.classList.add('hidden');
        }
        const t = s?.Turn ?? null;
        const serverStartedAt = Number(s?.TurnStartedAt) || 0;
        const turnChanged = (t !== null && t !== state.currentTurn);
        if (turnChanged) {
          state.currentTurn = t;
          state.orderedThisTurn = {}; // new turn → units may be ordered again
        }
        // Sync to server anchor when available — keeps Light/Dark
        // browsers identical regardless of when each opened.
        if (serverStartedAt > 0) {
          state.turnStartedAt = serverStartedAt;
        } else if (turnChanged || !state.turnStartedAt) {
          // Fallback: server didn't expose anchor yet → use local clock.
          state.turnStartedAt = Date.now();
        }
        updateCountdown();
        el.turnBadge.textContent = `Tur ${t ?? '-'}`;
        if (state.mapReady) paintCache(s);
        renderPopover();
      })
      .catch(e => console.error('state refresh failed', e));
  }

  function updateCountdown() {
    // Manual turn mode: show elapsed seconds since this turn began so
    // players have a sense of how long they've been deliberating.
    if (state.currentTurn === null || !state.turnStartedAt) {
      el.turnCountdown.textContent = 'Manuel';
      el.turnCountdown.classList.remove('countdown-urgent');
      return;
    }
    const elapsed = Math.max(0, Math.floor((Date.now() - state.turnStartedAt) / 1000));
    el.turnCountdown.textContent = `${elapsed} sn`;
    el.turnCountdown.classList.remove('countdown-urgent');
  }

  function paintCache(cache) {
    // Cache tek kaynak kabul edilir: harita rengi, yol kalinligi, secim ve
    // gizlilik isaretleri burada ayni anda yeniden cizilir.
    if (!cache) return;

    // Regions
    for (const [id, region] of Object.entries(cache.Regions || {})) {
      const g = document.querySelector(`[data-region-id="${id}"]`);
      if (!g) continue;
      const circle = g.querySelector('.region-circle');
      if (circle) circle.setAttribute('fill', CONTROL_COLOR[region.Control] || '#a5b1c2');
      g.classList.toggle('fortified', !!region.Fortified);
      paintBadge(g, id, cache);
    }

    // Paths. The dash encodes path COST: cost-2 paths carry the "dashed" class
    // in map.svg and stay broken (8,8), like the reference map; cost-1 stays
    // solid. Surveillance (0–3) shows as extra width + a row of pips at the
    // midpoint. Rebuild the pips fresh each repaint.
    document.querySelectorAll('.surv-pip').forEach(n => n.remove());
    for (const [id, path] of Object.entries(cache.Paths || {})) {
      const line = document.querySelector(`[data-path-id="${id}"]`);
      if (!line) continue;
      const color = PATH_STATUS_COLOR[path.Status] || '#888';
      line.setAttribute('stroke', color);
      const level = Math.min(path.SurveillanceLevel || 0, 3);
      const isCost2 = line.classList.contains('dashed'); // cost-2 marker from map.svg
      line.setAttribute('stroke-width', (isCost2 ? 4 : 3) + level);
      // Keep cost-2 dashed; cost-1 solid. Selected/targeted paths override the
      // dash via CSS !important, so this only affects ordinary paths.
      if (isCost2) line.setAttribute('stroke-dasharray', '8,8');
      else line.removeAttribute('stroke-dasharray');
      if (level > 0) paintSurvPips(line, level);
    }

    // Selection highlighting
    document.querySelectorAll('.region-node.selected').forEach(n => n.classList.remove('selected'));
    if (state.selectedRegion) {
      const sel = document.querySelector(`[data-region-id="${state.selectedRegion}"]`);
      if (sel) sel.classList.add('selected');
    }
    document.querySelectorAll('.map-path.selected').forEach(n => n.classList.remove('selected'));
    selectedPathsList().forEach(pid => {
      const ln = document.querySelector(`[data-path-id="${pid}"]`);
      if (ln) ln.classList.add('selected');
    });

    paintTargetGuidance();
    paintSelectedUnitRoute();
    paintRingBearer(cache);
    paintLastDetection();
  }

  // Highlights the selected unit's remaining route on the map (so the player
  // can see it before redirecting). Sticky: if a lagging instance's /game/state
  // omits the route, keep the last one shown for this unit to avoid flicker.
  function paintSelectedUnitRoute() {
    document.querySelectorAll('.map-path.on-route').forEach(l => l.classList.remove('on-route'));
    if (!state.selectedUnit) return;
    const uid = state.selectedUnit;
    const unit = state.cache?.Units?.[uid];
    const hasRouteField = unit && Array.isArray(unit.Route); // false for the Ring Bearer on a follower (route stripped)
    let paths = hasRouteField ? unit.Route.slice(unit.RouteIdx || 0) : [];

    if (hasRouteField) {
      // The cache is authoritative for this unit's route on this instance.
      if (paths.length > 0) state.pendingRoutes[uid] = paths.slice(); // refresh last-known (trimmed)
      else delete state.pendingRoutes[uid];                            // route finished/empty → forget
    } else if (Array.isArray(state.pendingRoutes[uid]) && state.pendingRoutes[uid].length) {
      // Route is hidden here (Ring Bearer served by a follower, or just assigned
      // and not yet processed) — fall back to the last-known route.
      paths = state.pendingRoutes[uid];
    }
    paths.forEach(pid => {
      const line = document.querySelector(`[data-path-id="${pid}"]`);
      if (line) line.classList.add('on-route');
    });
  }

  function paintBadge(g, regionId, cache) {
    const holder = g.querySelector('.badge-holder');
    if (!holder) return;
    holder.innerHTML = '';
    const counts = { FREE_PEOPLES: 0, SHADOW: 0 };
    for (const u of Object.values(cache.Units || {})) {
      if (u.CurrentRegion === regionId && u.Status === 'ACTIVE') {
        const side = u.Config?.Side;
        if (counts[side] !== undefined) counts[side]++;
      }
    }
    if (counts.FREE_PEOPLES > 0) holder.appendChild(makeBadge( 22, -22, counts.FREE_PEOPLES, CONTROL_COLOR.FREE_PEOPLES));
    if (counts.SHADOW       > 0) holder.appendChild(makeBadge(-22, -22, counts.SHADOW,       CONTROL_COLOR.SHADOW));
  }

  function makeBadge(cx, cy, count, fill) {
    const g = document.createElementNS(SVG_NS, 'g');
    g.setAttribute('class', 'unit-badge');
    const c = document.createElementNS(SVG_NS, 'circle');
    c.setAttribute('class', 'unit-badge-circle');
    c.setAttribute('cx', cx); c.setAttribute('cy', cy);
    c.setAttribute('r', 9); c.setAttribute('fill', fill);
    g.appendChild(c);
    const t = document.createElementNS(SVG_NS, 'text');
    t.setAttribute('class', 'unit-badge-text');
    t.setAttribute('x', cx); t.setAttribute('y', cy + 0.5);
    t.textContent = String(count);
    g.appendChild(t);
    return g;
  }

  function paintRingBearer(cache) {
    document.querySelectorAll('.rb-marker').forEach(n => n.remove());
    const rb = cache.Units?.['ring-bearer'];
    if (!rb || !rb.CurrentRegion) return; // DARK: CurrentRegion="" → no marker
    const g = document.querySelector(`[data-region-id="${rb.CurrentRegion}"]`);
    if (!g) return;
    const m = document.createElementNS(SVG_NS, 'circle');
    m.setAttribute('class', 'rb-marker');
    m.setAttribute('r', 30);
    m.setAttribute('fill', 'none');
    m.setAttribute('stroke', '#f4d03f');
    m.setAttribute('stroke-width', 3);
    g.insertBefore(m, g.querySelector('.region-circle'));
  }

  function paintTargetGuidance() {
    document.querySelectorAll('.region-node').forEach(node => {
      node.classList.remove('targetable', 'target-selected', 'target-muted');
    });
    document.querySelectorAll('.map-path').forEach(line => {
      line.classList.remove('targetable', 'target-selected', 'target-muted');
    });

    const schema = ORDER_PARAM_SCHEMA[state.selectedOrderType];
    if (!schema || schema.kind === 'none') return;

    const targets = targetOptionsFor(state.selectedOrderType);
    if (schema.kind === 'single-region') {
      document.querySelectorAll('.region-node').forEach(node => node.classList.add('target-muted'));
      targets.regions.forEach(regionId => {
        const node = document.querySelector(`[data-region-id="${regionId}"]`);
        if (node) node.classList.remove('target-muted');
        if (node) node.classList.add('targetable');
      });
      const selected = state.paramCollector[schema.field];
      if (selected) {
        const node = document.querySelector(`[data-region-id="${selected}"]`);
        if (node) node.classList.add('target-selected');
      }
      return;
    }

    if (schema.kind === 'single-path' || schema.kind === 'multi-path' || schema.kind === 'move-path') {
      document.querySelectorAll('.map-path').forEach(line => line.classList.add('target-muted'));
      targets.paths.forEach(pathId => {
        const line = document.querySelector(`[data-path-id="${pathId}"]`);
        if (line) line.classList.remove('target-muted');
        if (line) line.classList.add('targetable');
      });
      selectedPathsList().forEach(pathId => {
        const line = document.querySelector(`[data-path-id="${pathId}"]`);
        if (line) line.classList.add('target-selected');
      });
    }
  }

  // ---------- Popover ----------
  function renderPopover() {
    // Bolge karti hem bilgi paneli hem de emir verme noktasi olarak calisir.
    // Secili bolge yoksa kart ve hedef secim modu kapatilir.
    if (!state.selectedRegion) {
      hideTargetPrompt();
      hidePopover();
      return;
    }
    const r = state.cache?.Regions?.[state.selectedRegion];
    const name = REGION_DISPLAY_NAME[state.selectedRegion] || state.selectedRegion;
    el.popRegionTitle.textContent = name;
    if (r) {
      el.popRegionMeta.textContent =
        `${TERRAIN_LABEL[r.Terrain] || r.Terrain} | ${SIDE_LABEL[r.Control] || r.Control} | tehdit ${r.ThreatLevel ?? 0}` +
        (r.Fortified ? ' | güçlendirilmiş' : '');
    } else {
      el.popRegionMeta.textContent = '';
    }

    const wantedSide = SIDE_FOR_PLAYER[state.player];
    const myUnits = Object.entries(state.cache?.Units || {})
      .filter(([_, u]) => u.CurrentRegion === state.selectedRegion && u.Config?.Side === wantedSide && u.Status === 'ACTIVE')
      .map(([id, u]) => ({ id, u }));

    if (myUnits.length === 0) {
      el.popUnitsList.innerHTML = '<li class="empty-state">Bu şehirde sana ait karakter yok</li>';
    } else {
      el.popUnitsList.innerHTML = myUnits.map(({id, u}) => `
        <li data-unit-id="${id}" class="${state.selectedUnit === id ? 'selected' : ''}">
          <span class="unit-main">${escapeHTML(unitDisplayName(u, id))} <span class="meta">(${escapeHTML(UNIT_CLASS_LABEL[u.Config?.Class] || u.Config?.Class || '?')} | ${strengthHTML(u)}${u.CooldownCounter ? ` | bekleme ${u.CooldownCounter}` : ''})</span></span>
          <span class="unit-actions">
            <span class="unit-side ${u.Config?.Side}">${SIDE_LABEL[u.Config?.Side] || u.Config?.Side}</span>
            <button type="button" class="unit-select-btn" data-unit-id="${id}">
              ${state.selectedUnit === id ? 'Seçildi' : 'Seç'}
            </button>
          </span>
        </li>`).join('');
    }

    el.popOrderSection.classList.remove('hidden');
    renderSelectedUnitCard();
    refreshOrderControls();
    if (state.popoverHiddenForTarget) {
      hidePopover();
      updateTargetPrompt();
    } else {
      showPopover();
    }
  }

  function selectedUnitEntry() {
    // Secili unit id'sini cache icindeki guncel UnitSnapshot ile eslestirir.
    if (!state.selectedUnit) return null;
    const unit = state.cache?.Units?.[state.selectedUnit];
    return unit ? { id: state.selectedUnit, unit } : null;
  }

  function renderSelectedUnitCard() {
    // Emir panelinin ustundeki kucuk ozet, secili karakterin sinifini,
    // gucunu ve bekleme durumunu tek yerde gosterir.
    const entry = selectedUnitEntry();
    if (!entry) {
      el.selectedUnitCard.classList.add('placeholder');
      el.selectedUnitCard.innerHTML = `
        <strong>Karakter seçilmedi</strong>
        Emir vermek için yukarıdan bir karakter seç.
      `;
      return;
    }
    el.selectedUnitCard.classList.remove('placeholder');
    const unit = entry.unit;
    const unitClass = UNIT_CLASS_LABEL[unit.Config?.Class] || unit.Config?.Class || '?';
    const cooldown = unit.CooldownCounter ? ` | bekleme ${unit.CooldownCounter}` : '';
    const status = UNIT_STATUS_LABEL[unit.Status] || unit.Status || '?';
    el.selectedUnitCard.innerHTML = `
      <strong>${escapeHTML(unitDisplayName(unit, entry.id))}</strong>
      ${escapeHTML(unitClass)} | ${strengthHTML(unit)} | ${escapeHTML(status)}${escapeHTML(cooldown)}
    `;
  }

  function showPopover() {
    el.popover.classList.remove('hidden');
    positionPopover();
  }

  function hidePopover() {
    el.popover.classList.add('hidden');
  }

  function mapTargetSchema() {
    // none disindaki order tipleri harita uzerinden hedef toplar.
    const schema = ORDER_PARAM_SCHEMA[state.selectedOrderType];
    return schema && schema.kind !== 'none' ? schema : null;
  }

  function hideTargetPrompt() {
    state.popoverHiddenForTarget = false;
    el.targetPrompt.classList.add('hidden');
  }

  function updateTargetPrompt(kind = '', overrideText = '') {
    // Popover hedef secimi sirasinda kapanir; bu alttaki prompt oyuncuya
    // siradaki tiklamanin ne anlama geldigini hatirlatir.
    const schema = mapTargetSchema();
    if (!state.popoverHiddenForTarget || !schema) {
      el.targetPrompt.classList.add('hidden');
      return;
    }

    let text = overrideText || schema.instruction || 'Haritadan hedef seç.';
    if (!overrideText && schema.kind === 'multi-path') {
      const count = selectedPathsList().length;
      text = count > 0
        ? `${count} yol seçildi. Devam etmek için sıradaki parlayan yolu seç veya Bitti'ye bas.`
        : schema.instruction;
    }

    el.targetPromptText.textContent = text;
    el.targetPrompt.className = 'target-prompt';
    if (kind === 'error' || kind === 'success') el.targetPrompt.classList.add(kind);
    el.targetPromptDone.hidden = !(schema.kind === 'multi-path' && isOrderReady());
    el.targetPrompt.classList.remove('hidden');
  }

  function beginTargetSelection() {
    // Hedef haritadan secilirken karti saklamak, tiklanabilir bolge/yol
    // katmanlarini daha rahat kullanmayi saglar.
    const schema = mapTargetSchema();
    if (!schema) {
      hideTargetPrompt();
      showPopover();
      return;
    }
    state.popoverHiddenForTarget = true;
    hidePopover();
    updateTargetPrompt('active');
  }

  function finishTargetSelection() {
    if (!state.popoverHiddenForTarget) return;
    state.popoverHiddenForTarget = false;
    el.targetPrompt.classList.add('hidden');
    showPopover();
  }

  function syncTargetSelectionAfterPick() {
    // Tek hedefli emirlerde secim tamamlaninca karta donulur; rota gibi coklu
    // hedeflerde oyuncu Bitti'ye basana kadar haritada kalir.
    if (!state.popoverHiddenForTarget) return;
    const schema = mapTargetSchema();
    if (!schema) {
      finishTargetSelection();
      return;
    }
    if (schema.kind === 'multi-path') {
      updateTargetPrompt();
      return;
    }
    if (isOrderReady()) finishTargetSelection();
    else updateTargetPrompt();
  }

  function positionPopover() {
    if (!state.selectedRegion) return;
    const node = document.querySelector(`[data-region-id="${state.selectedRegion}"] .region-circle`)
              || document.querySelector(`[data-region-id="${state.selectedRegion}"]`);
    if (!node) return;
    const pane = el.mapPane.getBoundingClientRect();
    const nodeRect = node.getBoundingClientRect();

    // Anchor: right of the region by default, clamped to map pane.
    const popW = el.popover.offsetWidth || 320;
    const popH = el.popover.offsetHeight || 280;
    let left = nodeRect.right - pane.left + 14;
    let top  = nodeRect.top   - pane.top  - 10;

    if (left + popW > pane.width - 8) {
      // Not enough space on the right → flip to left.
      left = nodeRect.left - pane.left - popW - 14;
    }
    if (left < 8) left = 8;
    if (top + popH > pane.height - 8) top = pane.height - popH - 8;
    if (top < 8) top = 8;

    el.popover.style.left = left + 'px';
    el.popover.style.top  = top + 'px';
  }

  function refreshOrderControls() {
    // Backend, bir karakterin bu tur hangi emirleri verebilecegini soyler.
    // UI burada yalnizca hedefi olmayan/gecersiz kalan secenekleri filtreler.
    if (!state.selectedUnit) {
      state.availableOrderTypes = [];
      el.actionCards.innerHTML = '<p class="empty-action">Önce bu şehirdeki bir karakteri seç.</p>';
      el.orderInstruction.className = 'hint active';
      el.orderInstruction.textContent = 'Karakter seçilince yapılabilir eylemler burada görünecek.';
      el.paramDisplay.innerHTML = '<em>Henüz karakter seçilmedi.</em>';
      el.orderSummary.classList.add('hidden');
      el.orderSummary.innerHTML = '';
      el.submitOrderBtn.disabled = true;
      el.submitOrderBtn.textContent = 'Onayla';
      return;
    }

    if (state.orderedThisTurn[state.selectedUnit]) {
      // Already ordered this turn — skip the fetch and show the wait message.
      state.availableOrderTypes = [];
      state.selectedOrderType = '';
      renderActionCards();
      renderOrderForm();
      return;
    }

    el.actionCards.innerHTML = '<p class="empty-action">Eylemler yükleniyor...</p>';
    const requestedUnit = state.selectedUnit;
    const requestedPlayer = state.player;
    api(`/orders/available?unitId=${state.selectedUnit}&playerId=${state.player}`)
      .then(resp => {
        if (state.selectedUnit !== requestedUnit || state.player !== requestedPlayer) return;
        // A unit either has a route (→ "Rotayı Değiştir") or it doesn't
        // (→ "Rota Ata"); never show both. Both build a fresh route.
        const hasRoute = unitHasRoute(state.selectedUnit);
        const types = (resp.available || [])
          .filter(t => ORDER_PARAM_SCHEMA[t])
          .filter(t => {
            if (t === 'ASSIGN_ROUTE') return !hasRoute;
            if (t === 'REDIRECT_UNIT') return hasRoute;
            return true;
          })
          .filter(t => orderHasUsableTarget(t));
        state.availableOrderTypes = types;
        if (!types.includes(state.selectedOrderType)) {
          state.selectedOrderType = '';
          state.paramCollector = {};
        }
        renderActionCards();
        renderOrderForm();
        paintCache(state.cache);
      })
      .catch(e => {
        if (state.selectedUnit !== requestedUnit || state.player !== requestedPlayer) return;
        state.availableOrderTypes = [];
        el.actionCards.innerHTML = '<p class="empty-action error">Eylemler alınamadı.</p>';
        setHint('Eylem listesi alınamadı: ' + e.message, 'error');
      });
  }

  function renderActionCards() {
    // Emir kartlari config/schema odakli cizilir; yeni bir emir tipi eklemek
    // icin once ui-config.js tarafindaki ORDER_PARAM_SCHEMA tamamlanir.
    if (!state.selectedUnit) return;
    if (state.orderedThisTurn[state.selectedUnit]) {
      el.actionCards.innerHTML = '<p class="empty-action">Bu karakter bu tur emrini verdi. Sonraki tura kadar bekle.</p>';
      return;
    }
    const types = state.availableOrderTypes || [];
    if (types.length === 0) {
      el.actionCards.innerHTML = '<p class="empty-action">Bu tur yapılabilir eylem yok.</p>';
      return;
    }

    el.actionCards.innerHTML = types.map(type => {
      const schema = ORDER_PARAM_SCHEMA[type];
      const selected = state.selectedOrderType === type ? ' selected' : '';
      return `
        <button type="button" class="action-card${selected}" data-order-type="${type}">
          <strong>${escapeHTML(schema.title)}</strong>
          <span>${escapeHTML(schema.description)}</span>
        </button>`;
    }).join('');

  }

  function renderOrderForm() {
    // Secili emir tipinin hedef alanini gosterir ve "Onayla" butonunu yalniz
    // gerekli parametreler toplandiginda aktif eder.
    const ot = state.selectedOrderType;
    if (!ot) {
      el.orderInstruction.className = 'hint active';
      el.orderInstruction.textContent = state.selectedUnit
        ? 'Bir eylem kartı seç.'
        : 'Karakter seçilince eylem kartları açılacak.';
      el.paramDisplay.innerHTML = '<em>Henüz eylem seçilmedi.</em>';
      el.orderSummary.classList.add('hidden');
      el.orderSummary.innerHTML = '';
      el.submitOrderBtn.disabled = true;
      el.submitOrderBtn.textContent = 'Onayla';
      return;
    }
    const schema = ORDER_PARAM_SCHEMA[ot];
    if (!schema) {
      el.orderInstruction.textContent = `Desteklenmeyen eylem: ${ot}`;
      el.orderSummary.classList.add('hidden');
      el.orderSummary.innerHTML = '';
      el.submitOrderBtn.disabled = true;
      return;
    }
    el.orderInstruction.className = 'hint active';
    el.orderInstruction.textContent = schema.instruction;

    let html = '';
    if (schema.kind === 'none') {
      html = `<em>${escapeHTML(schema.empty)}</em>`;
    } else if (schema.kind === 'multi-path') {
      const list = state.paramCollector[schema.field] || [];
      html = list.length === 0
        ? `<em>${escapeHTML(schema.empty)}</em>`
        : list.map(p => `<span class="ptag">${escapeHTML(pathLabel(p))}</span>`).join('');
    } else if (schema.kind === 'single-path') {
      const v = state.paramCollector[schema.field];
      html = v ? `<span class="ptag">${escapeHTML(pathLabel(v))}</span>` : `<em>${escapeHTML(schema.empty)}</em>`;
    } else if (schema.kind === 'move-path') {
      const p = state.paramCollector[schema.pathField];
      html = p ? `<span class="ptag">${escapeHTML(pathLabel(p))}</span>` : `<em>${escapeHTML(schema.empty)}</em>`;
    } else if (schema.kind === 'single-region') {
      const v = state.paramCollector[schema.field];
      html = v ? `<span class="ptag">${escapeHTML(regionLabel(v))}</span>` : `<em>${escapeHTML(schema.empty)}</em>`;
    }
    el.paramDisplay.innerHTML = html;
    const ready = isOrderReady();
    el.submitOrderBtn.disabled = !ready;
    el.submitOrderBtn.textContent = schema.confirm || 'Onayla';
    renderOrderSummary(ready);
  }

  // Effective strength per unit, applying co-located same-side leadership
  // (mirrors engine combat.go effectiveStrength).
  function effWithLeadership(group) {
    const leaders = group.filter(u => u.Config?.Leadership && u.Status === 'ACTIVE');
    return group.filter(u => u.Status === 'ACTIVE').map(u => {
      let bonus = 0;
      for (const l of leaders) {
        if (l !== u && l.Config?.Side === u.Config?.Side) bonus += (l.Config?.LeadershipBonus || 0);
      }
      const base = u.CurrentStrength ?? 0;
      return { unit: u, base, bonus, eff: base + bonus };
    });
  }

  // Client-side preview of the spec §4.1 formula: my co-located force (stagingRegion)
  // attacking targetRegion. Terrain/fortification boost the defender side.
  function combatPreview(stagingRegion, targetRegion, playerSide) {
    const units = Object.values(state.cache?.Units || {});
    const attackers = units.filter(u => u.CurrentRegion === stagingRegion && u.Config?.Side === playerSide && u.Status === 'ACTIVE');
    const defenders = units.filter(u => u.CurrentRegion === targetRegion && u.Config?.Side !== playerSide && u.Status === 'ACTIVE');
    const region = state.cache?.Regions?.[targetRegion] || {};
    const anyIgnores = attackers.some(u => u.Config?.IgnoresFortress);
    let terrain = region.Terrain === 'FORTRESS' ? 2 : (region.Terrain === 'MOUNTAINS' ? 1 : 0);
    if (anyIgnores) terrain = 0;
    const fortify = region.Fortified ? 2 : 0;
    const atkEff = effWithLeadership(attackers);
    const defEff = effWithLeadership(defenders);
    const atkPower = atkEff.reduce((s, x) => s + x.eff, 0);
    const defPower = defEff.reduce((s, x) => s + x.eff, 0) + terrain + fortify;
    return { attackerSide: playerSide, atkEff, defEff, terrain, fortify, atkPower, defPower };
  }

  function cbCol(label, color, effList, isDefender, terrain, fortify, total) {
    const rows = effList.map(x =>
      `<div class="cb-row">${escapeHTML(unitDisplayName(x.unit))} <b>${x.eff}</b>${x.bonus ? ` <span class="cb-lead">(${x.base}+${x.bonus})</span>` : ''}</div>`
    ).join('');
    const extra = isDefender
      ? (terrain ? `<div class="cb-row cb-bonus">Arazi +${terrain}</div>` : '') +
        (fortify ? `<div class="cb-row cb-bonus">Sur +${fortify}</div>` : '')
      : '';
    return `<div class="cb-col"><div class="cb-head" style="color:${color}">${label} <b>${total}</b></div>${rows || '<div class="cb-row cb-empty">—</div>'}${extra}</div>`;
  }

  function combatPreviewHTML(p) {
    const lightAtk = p.attackerSide === 'FREE_PEOPLES';
    const left = cbCol('LIGHT', '#4b7bec', lightAtk ? p.atkEff : p.defEff, !lightAtk, p.terrain, p.fortify, lightAtk ? p.atkPower : p.defPower);
    const right = cbCol('DARK', '#eb3b5a', lightAtk ? p.defEff : p.atkEff, lightAtk, p.terrain, p.fortify, lightAtk ? p.defPower : p.atkPower);
    const win = p.atkPower > p.defPower;
    const verdict = win ? 'Saldıran KAZANIR' : 'Saldıran kaybeder (her saldıran −1)';
    return `<div class="combat-preview">${left}<div class="cb-vs">vs</div>${right}<div class="cb-verdict ${win ? 'win' : 'lose'}">${verdict}</div></div>`;
  }

  function renderOrderSummary(ready) {
    if (!state.selectedOrderType || !state.selectedUnit) {
      el.orderSummary.classList.add('hidden');
      el.orderSummary.innerHTML = '';
      return;
    }

    const order = state.selectedOrderType;
    const schema = ORDER_PARAM_SCHEMA[order];
    const params = describeSelectedParams(schema);
    const entry = selectedUnitEntry();
    const unitName = unitDisplayName(entry?.unit, state.selectedUnit);
    const regionName = regionLabel(entry?.unit?.CurrentRegion || state.selectedRegion);
    const status = ready ? 'Onaya hazır' : 'Hedef bekleniyor';

    // For an attack with a chosen target, show the power balance (Light vs Dark).
    let preview = '';
    if (order === 'ATTACK_REGION' && state.paramCollector.targetRegion && entry?.unit?.CurrentRegion) {
      preview = combatPreviewHTML(
        combatPreview(entry.unit.CurrentRegion, state.paramCollector.targetRegion, SIDE_FOR_PLAYER[state.player])
      );
    }

    el.orderSummary.classList.remove('hidden');
    el.orderSummary.innerHTML = `
      <strong>${escapeHTML(status)}</strong><br>
      ${escapeHTML(unitName)} - ${escapeHTML(schema.title)}<br>
      Konum: ${escapeHTML(regionName)}${params ? `<br>Hedef: ${escapeHTML(params)}` : ''}
    ` + preview;
  }

  function describeSelectedParams(schema) {
    if (!schema || schema.kind === 'none') return schema?.empty || 'Ek hedef yok';
    const value = state.paramCollector[schema.field];
    if (!value) return '';
    if (Array.isArray(value)) return value.map(pathLabel).join(' > ');
    if (schema.kind === 'single-region') return regionLabel(value);
    // move-path: show the edge ("Region A > Region B"), like a route step.
    if (schema.kind === 'move-path') return pathLabel(state.paramCollector[schema.pathField]);
    return pathLabel(value);
  }

  function isOrderReady() {
    const ot = state.selectedOrderType;
    if (!ot || !state.selectedUnit) return false;
    const schema = ORDER_PARAM_SCHEMA[ot];
    if (!schema) return false;
    if (schema.kind === 'none') return true;
    const v = state.paramCollector[schema.field];
    if (schema.kind === 'multi-path') return Array.isArray(v) && v.length > 0;
    return !!v;
  }

  function selectedPathsList() {
    const ot = state.selectedOrderType;
    if (!ot) return [];
    const schema = ORDER_PARAM_SCHEMA[ot];
    if (!schema) return [];
    if (schema.kind === 'multi-path') return state.paramCollector[schema.field] || [];
    if (schema.kind === 'single-path') {
      const v = state.paramCollector[schema.field];
      return v ? [v] : [];
    }
    if (schema.kind === 'move-path') {
      const v = state.paramCollector[schema.pathField];
      return v ? [v] : [];
    }
    return [];
  }

  function orderHasUsableTarget(orderType) {
    // Listede yalnizca su anda uygulanabilir emirleri tutarak oyuncunun
    // bos hedef secmesine gerek kalmaz.
    const schema = ORDER_PARAM_SCHEMA[orderType];
    if (!schema) return false;
    if (schema.kind === 'none') return canUseNoTargetOrder(orderType);
    if (state.selectedOrderType === orderType && isOrderReady()) return true;
    const targets = targetOptionsFor(orderType);
    if (schema.kind === 'single-region') return targets.regions.length > 0;
    return targets.paths.length > 0;
  }

  function canUseNoTargetOrder(orderType) {
    // Hedefsiz emirler de kosula bagli olabilir; ornegin yuzugu yok etmek
    // icin Ring Bearer'in yok etme bolgesinde olmasi gerekir.
    const entry = selectedUnitEntry();
    const unit = entry?.unit;
    if (!unit) return false;
    if (orderType === 'DESTROY_RING') {
      return state.cache?.Regions?.[unit.CurrentRegion]?.SpecialRole === 'RING_DESTRUCTION_SITE';
    }
    if (orderType === 'FORTIFY_REGION') {
      return !!unit.Config?.CanFortify && !!unit.CurrentRegion;
    }
    return true;
  }

  function unitHasRoute(unitId) {
    // True if the unit currently has a remaining route — from the cache, or a
    // route just assigned this turn (pendingRoutes, before it is processed).
    const u = state.cache?.Units?.[unitId];
    const cacheRoute = !!(u && Array.isArray(u.Route) && u.Route.slice(u.RouteIdx || 0).length > 0);
    const pending = Array.isArray(state.pendingRoutes[unitId]) && state.pendingRoutes[unitId].length > 0;
    return cacheRoute || pending;
  }

  function targetOptionsFor(orderType) {
    // Haritada parlayacak hedefleri hesaplar. Bu UI filtresi, backend
    // validation yerine gecmez; sadece oyuncuya dogru secim alanini gosterir.
    const entry = selectedUnitEntry();
    const unit = entry?.unit;
    if (!unit || !unit.CurrentRegion) return { paths: [], regions: [] };

    if (orderType === 'ASSIGN_ROUTE') {
      const selected = state.paramCollector.pathIds || [];
      const cursor = routeCursor(unit.CurrentRegion, selected);
      const paths = adjacentPathIds(cursor)
        .filter(pid => !selected.includes(pid))
        .filter(pid => selected.length > 0 || pathStatus(pid) !== 'BLOCKED');
      return { paths, regions: [] };
    }

    if (orderType === 'REDIRECT_UNIT') {
      // Build a fresh route from the unit's current position, exactly like
      // ASSIGN_ROUTE — "Rotayı Değiştir" simply re-creates the route from scratch.
      const selected = state.paramCollector.newPathIds || [];
      const cursor = routeCursor(unit.CurrentRegion, selected);
      const paths = adjacentPathIds(cursor)
        .filter(pid => !selected.includes(pid))
        .filter(pid => selected.length > 0 || pathStatus(pid) !== 'BLOCKED');
      return { paths, regions: [] };
    }

    if (orderType === 'BLOCK_PATH' || orderType === 'SEARCH_PATH') {
      return { paths: adjacentPathIds(unit.CurrentRegion), regions: [] };
    }

    if (orderType === 'MAIA_ABILITY') {
      if (unit.Disabled || (unit.CooldownCounter || 0) > 0 || !unit.Config?.Maia) {
        return { paths: [], regions: [] };
      }
      const adjacent = adjacentPathIds(unit.CurrentRegion);
      if (unit.Config?.Side === 'FREE_PEOPLES') {
        return { paths: adjacent.filter(pid => pathStatus(pid) === 'BLOCKED'), regions: [] };
      }
      const allowed = unit.Config?.MaiaAbilityPaths || [];
      return { paths: adjacent.filter(pid => allowed.includes(pid)), regions: [] };
    }

    if (orderType === 'ATTACK_REGION') {
      const side = unit.Config?.Side;
      const regions = neighborRegionIds(unit.CurrentRegion)
        .filter(regionId => isEnemyControlled(regionId, side));
      return { paths: [], regions };
    }

    if (orderType === 'REINFORCE_REGION') {
      // Standard movement, shown like the Ring Bearer's route: highlight the
      // adjacent paths; clicking one moves the unit to its far endpoint
      // (spec §5, one hop). Resolution path→region happens on click.
      return { paths: adjacentPathIds(unit.CurrentRegion), regions: [] };
    }

    if (orderType === 'DEPLOY_NAZGUL') {
      // Nazgul deployment is long-range: any region except the current one.
      const regions = Object.keys(state.cache?.Regions || {})
        .filter(regionId => regionId !== unit.CurrentRegion);
      return { paths: [], regions };
    }

    return { paths: [], regions: [] };
  }

  function routeCursor(startRegion, selectedPathIds) {
    // Cok adimli rota seciminde imlec son secilen yolun diger ucuna ilerler.
    let cursor = startRegion;
    for (const pathId of selectedPathIds) {
      const info = pathInfo(pathId);
      if (!info) break;
      if (info.from === cursor) cursor = info.to;
      else if (info.to === cursor) cursor = info.from;
      else break;
    }
    return cursor;
  }

  function pathInfo(pathId) {
    // SVG path elementlerindeki data-* alanlari map.conf ile ayni id'leri tasir.
    const line = document.querySelector(`[data-path-id="${pathId}"]`);
    if (!line) return null;
    return {
      id: pathId,
      from: line.dataset.from,
      to: line.dataset.to,
      cost: Number(line.dataset.cost || 0),
    };
  }

  function pathStatus(pathId) {
    return state.cache?.Paths?.[pathId]?.Status || 'OPEN';
  }

  function adjacentPathIds(regionId) {
    // Bir bolgeden cikan tum path id'leri SVG uzerinden okunur.
    if (!regionId) return [];
    return Array.from(document.querySelectorAll('.map-path'))
      .filter(line => line.dataset.from === regionId || line.dataset.to === regionId)
      .map(line => line.dataset.pathId);
  }

  function neighborRegionIds(regionId) {
    return adjacentPathIds(regionId)
      .map(pathId => {
        const info = pathInfo(pathId);
        if (!info) return null;
        return info.from === regionId ? info.to : info.from;
      })
      .filter(Boolean);
  }

  function isEnemyControlled(regionId, side) {
    const control = state.cache?.Regions?.[regionId]?.Control;
    if (side === 'FREE_PEOPLES') return control === 'SHADOW';
    if (side === 'SHADOW') return control === 'FREE_PEOPLES';
    return false;
  }

  // ---------- Interaction ----------
  function onRegionClick(regionId) {
    // Normal modda bolge secilir; hedef secim modunda tiklama emir parametresi
    // olarak degerlendirilir.
    const schema = ORDER_PARAM_SCHEMA[state.selectedOrderType];
    if (schema && schema.kind !== 'single-region') {
      setHint(schema.kind === 'none' ? 'Bu eylem için haritadan hedef seçilmez.' : schema.instruction, 'active');
      return;
    }
    if (schema && schema.kind === 'single-region') {
      const targets = targetOptionsFor(state.selectedOrderType).regions;
      if (!targets.includes(regionId)) {
        setHint('Bu bölge bu eylem için geçerli hedef değil.', 'error');
        return;
      }
      state.paramCollector[schema.field] = regionId;
      renderOrderForm();
      paintCache(state.cache);
      syncTargetSelectionAfterPick();
      return;
    }
    state.selectedRegion = regionId;
    state.selectedUnit = null;
    state.selectedOrderType = '';
    state.paramCollector = {};
    state.availableOrderTypes = [];
    hideTargetPrompt();
    paintCache(state.cache);
    renderPopover();
  }

  function onPathClick(pathId) {
    // Yol tiklamalari yalniz path hedefi isteyen emirlerde anlamlidir.
    const schema = ORDER_PARAM_SCHEMA[state.selectedOrderType];
    console.log('[path-click]', pathId, 'orderType:', state.selectedOrderType, 'schema.kind:', schema?.kind);
    if (!schema) { console.log('  no schema — ignoring'); return; }
    if (schema.kind === 'single-region' || schema.kind === 'none') {
      setHint(schema.kind === 'single-region' ? 'Bu eylem için bölge seçmelisin.' : 'Bu eylem için hedef seçilmez.', 'active');
      return;
    }
    const targets = targetOptionsFor(state.selectedOrderType).paths;
    console.log('  targets:', targets, 'paramCollector:', JSON.stringify(state.paramCollector));
    if (schema.kind === 'single-path') {
      if (!targets.includes(pathId)) {
        setHint('Bu yol bu eylem için geçerli hedef değil.', 'error');
        console.log('  single-path rejected — not in targets');
        return;
      }
      state.paramCollector[schema.field] = pathId;
    } else if (schema.kind === 'move-path') {
      if (!targets.includes(pathId)) {
        setHint('Bu yol bu eylem için geçerli hedef değil.', 'error');
        return;
      }
      // Resolve the clicked edge to the region at its far end — that is the
      // unit's destination and the payload's targetRegion.
      const cur = selectedUnitEntry()?.unit?.CurrentRegion;
      const info = pathInfo(pathId);
      const dest = info ? (info.from === cur ? info.to : info.from) : null;
      if (!dest) {
        setHint('Yolun ucu okunamadı.', 'error');
        return;
      }
      state.paramCollector[schema.pathField] = pathId;
      state.paramCollector[schema.field] = dest;
    } else if (schema.kind === 'multi-path') {
      const list = state.paramCollector[schema.field] || [];
      const existingIdx = list.indexOf(pathId);
      console.log('  multi-path: existingIdx=', existingIdx, 'list-before=', list.slice());
      if (existingIdx >= 0) {
        list.splice(existingIdx);
        console.log('  truncated list from index', existingIdx);
      } else if (targets.includes(pathId)) {
        list.push(pathId);
        console.log('  pushed; list-after=', list.slice());
      } else {
        setHint('Bu yol sıradaki geçerli rota adımı değil.', 'error');
        console.log('  multi-path rejected — not in targets');
        return;
      }
      state.paramCollector[schema.field] = list;
    } else {
      return;
    }
    renderOrderForm();
    paintCache(state.cache);
    syncTargetSelectionAfterPick();
  }

  function onUnitSelected(unitId) {
    // Karakter degistiginde onceki emir/parametre secimleri temizlenir.
    if (!unitId) return;
    const unit = state.cache?.Units?.[unitId];
    if (!unit || unit.CurrentRegion !== state.selectedRegion) {
      setHint('Bu karakter şu anda seçili şehirde değil.', 'error');
      return;
    }
    state.selectedUnit = unitId;
    state.selectedOrderType = '';
    state.paramCollector = {};
    state.availableOrderTypes = [];
    state.shownRoute = null; // drop the previous unit's route highlight
    hideTargetPrompt();
    el.popUnitsList.querySelectorAll('li[data-unit-id]').forEach(li => {
      li.classList.toggle('selected', li.dataset.unitId === unitId);
      const btn = li.querySelector('.unit-select-btn');
      if (btn) btn.textContent = li.dataset.unitId === unitId ? 'Seçildi' : 'Seç';
    });
    renderSelectedUnitCard();
    el.actionCards.innerHTML = '<p class="empty-action">Eylemler yükleniyor...</p>';
    renderOrderForm();
    renderPopover();
    paintCache(state.cache); // paint the selected unit's route right away
  }

  function onActionSelected(orderType) {
    // Emir secimi, hedef toplama seklini ORDER_PARAM_SCHEMA uzerinden belirler.
    if (!state.availableOrderTypes.includes(orderType)) return;
    state.selectedOrderType = orderType;
    state.paramCollector = {};
    renderActionCards();
    renderOrderForm();
    paintCache(state.cache);
    if (mapTargetSchema()) {
      beginTargetSelection();
    } else {
      hideTargetPrompt();
      showPopover();
    }
    setHint('', '');
  }

  function cancelOrder() {
    state.selectedOrderType = '';
    state.paramCollector = {};
    const returnToCard = state.popoverHiddenForTarget;
    hideTargetPrompt();
    renderActionCards();
    renderOrderForm();
    paintCache(state.cache);
    if (returnToCard && state.selectedRegion) showPopover();
    setHint('Eylem temizlendi.', '');
  }

  function submitOrder() {
    // UI sadece JSON order gonderir; Kafka'ya yazma ve asil validation backend
    // ile Streams topolojilerinin sorumlulugudur.
    const ready = isOrderReady();
    console.log('[submit] clicked. ready=', ready, 'orderType=', state.selectedOrderType, 'unit=', state.selectedUnit, 'collector=', JSON.stringify(state.paramCollector));
    if (!ready) {
      console.log('[submit] aborted — order not ready');
      return;
    }
    const ot = state.selectedOrderType;
    const schema = ORDER_PARAM_SCHEMA[ot];
    const turn = state.cache?.Turn ?? 0;
    const payload = {
      orderType: ot,
      playerId:  state.player,
      unitId:    state.selectedUnit,
      turn,
    };
    if (schema.kind !== 'none') {
      payload[schema.field] = state.paramCollector[schema.field];
    }
    const submittedUnit = state.selectedUnit;
    const submittedRoute = (ot === 'ASSIGN_ROUTE' || ot === 'REDIRECT_UNIT')
      ? (state.paramCollector[schema.field] || []).slice() : null;
    console.log('[submit] POST /order payload=', payload);

    el.submitOrderBtn.disabled = true;
    el.submitOrderBtn.textContent = 'Onaylanıyor...';
    api('/order', { method: 'POST', body: JSON.stringify(payload) })
      .then(() => {
        const actionTitle = ORDER_PARAM_SCHEMA[ot]?.title || ot;
        setHint(`Emir kabul edildi: ${actionTitle} (tur ${turn})`, 'success');
        // One order per unit per turn (backend Rule 8 enforces; reflect it here).
        if (submittedUnit) {
          state.orderedThisTurn[submittedUnit] = true;
          // Remember a just-assigned route so it shows on the map before the
          // turn is processed (the cache reflects it only after end-turn).
          if (submittedRoute && submittedRoute.length) state.pendingRoutes[submittedUnit] = submittedRoute;
        }
        state.selectedOrderType = '';
        state.paramCollector = {};
        hideTargetPrompt();
        renderActionCards();
        renderOrderForm();
        paintCache(state.cache);
      })
      .catch(e => {
        setHint('Emir gönderilemedi: ' + e.message, 'error');
        el.submitOrderBtn.disabled = !isOrderReady();
      })
      .finally(() => {
        el.submitOrderBtn.textContent = ORDER_PARAM_SCHEMA[state.selectedOrderType]?.confirm || 'Onayla';
      });
  }

  function setHint(msg, kind = '') {
    el.orderHint.className = 'hint ' + kind;
    el.orderHint.textContent = msg;
    if (state.popoverHiddenForTarget && msg) {
      updateTargetPrompt(kind, msg);
    }
  }

  // ---------- Boot / wire-up ----------
  el.playerSelect.addEventListener('change', () => {
    state.player = el.playerSelect.value;
    document.body.classList.remove('side-LIGHT', 'side-DARK');
    document.body.classList.add('side-' + state.player);
    state.selectedRegion = null;
    state.selectedUnit = null;
    state.selectedOrderType = '';
    state.paramCollector = {};
    state.availableOrderTypes = [];
    hideTargetPrompt();
    hidePopover();
    el.routesBtn.disabled    = state.player !== 'LIGHT';
    el.interceptBtn.disabled = state.player !== 'DARK';
    connectSSE();
    refreshState();
  });

  el.startGameBtn.addEventListener('click', () => {
    el.startGameBtn.disabled = true;
    // Hard-reset every per-game UI bit so NOTHING from the previous game lingers
    // (stale routes, detection marker, "ordered this turn", selection). The
    // turn-0 refresh block is gated on maxTurnSeen>0, which we clear here, so it
    // won't run on the browser that pressed Start — do the cleanup explicitly.
    state.maxTurnSeen = -1;     // accept the new turn-0 state (legitimate reset)
    state.currentTurn = null;
    state.gameOverShown = false;
    state.pendingRoutes = {};
    state.shownRoute = null;
    state.lastDetection = null;
    state.orderedThisTurn = {};
    state.selectedRegion = null;
    state.selectedUnit = null;
    state.selectedOrderType = '';
    state.paramCollector = {};
    state.availableOrderTypes = [];
    document.querySelector('.gameover-modal')?.remove();
    hideTargetPrompt();
    hidePopover();
    if (state.mapReady) paintCache(state.cache);
    api('/game/start', { method: 'POST', body: JSON.stringify({ mode: 'HVH' }) })
      .then(resp => {
        setHint('Oyun başladı - tur ' + (resp.turn ?? '?'), 'success');
        state.gameStarted = true;
        el.gameOverlay.classList.add('hidden');
        setTimeout(refreshState, 800);
      })
      .catch(e => setHint('Oyun başlatılamadı: ' + e.message, 'error'))
      .finally(() => { el.startGameBtn.disabled = false; });
  });

  el.endTurnBtn.addEventListener('click', () => {
    el.endTurnBtn.disabled = true;
    api('/game/end-turn', { method: 'POST', body: '{}' })
      .then(() => setHint('Tur ilerletme isteği gönderildi.', 'success'))
      .catch(e => setHint('Tur ilerletme başarısız: ' + e.message, 'error'))
      .finally(() => {
        setTimeout(() => { el.endTurnBtn.disabled = false; }, 1500);
      });
  });

  el.submitOrderBtn.addEventListener('click', submitOrder);
  el.cancelOrderBtn.addEventListener('click', cancelOrder);
  el.targetPrompt.addEventListener('click', (e) => {
    e.stopPropagation();
  });
  el.targetPromptDone.addEventListener('click', (e) => {
    e.preventDefault();
    e.stopPropagation();
    if (isOrderReady()) finishTargetSelection();
  });
  el.targetPromptCancel.addEventListener('click', (e) => {
    e.preventDefault();
    e.stopPropagation();
    cancelOrder();
  });
  el.popover.addEventListener('click', (e) => {
    e.stopPropagation();
  });
  el.popUnitsList.addEventListener('click', (e) => {
    const target = e.target instanceof Element ? e.target : e.target?.parentElement;
    const item = target?.closest('li[data-unit-id]');
    if (!item || !el.popUnitsList.contains(item)) return;
    e.preventDefault();
    e.stopPropagation();
    onUnitSelected(item.dataset.unitId);
  });
  el.actionCards.addEventListener('click', (e) => {
    const target = e.target instanceof Element ? e.target : e.target?.parentElement;
    const card = target?.closest('.action-card');
    if (!card || !el.actionCards.contains(card)) return;
    e.preventDefault();
    e.stopPropagation();
    onActionSelected(card.dataset.orderType);
  });

  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (state.selectedOrderType) {
      cancelOrder();
    } else {
      closePopover();
    }
  });

  el.popCloseBtn.addEventListener('click', closePopover);

  // Click outside popover (but inside map pane) -> close.
  el.mapPane.addEventListener('click', (e) => {
    if (el.popover.classList.contains('hidden')) return;
    const target = e.target instanceof Element ? e.target : e.target?.parentElement;
    if (target?.closest('#regionPopover')) return;
    if (state.selectedOrderType) {
      setHint('Hedef seçmek için haritadaki parlayan şehir/yollara tıkla.', 'active');
      return;
    }
    closePopover();
  });

  function closePopover() {
    state.selectedRegion = null;
    state.selectedUnit = null;
    state.selectedOrderType = '';
    state.paramCollector = {};
    state.availableOrderTypes = [];
    hideTargetPrompt();
    hidePopover();
    paintCache(state.cache);
  }

  window.addEventListener('resize', () => {
    if (!el.popover.classList.contains('hidden')) positionPopover();
  });

  el.routesBtn.addEventListener('click', () => {
    el.analysisOutput.textContent = 'hesaplanıyor...';
    api(`/analysis/routes?playerId=${state.player}`)
      .then(resp => el.analysisOutput.textContent = JSON.stringify(resp, null, 2))
      .catch(e   => el.analysisOutput.textContent = 'error: ' + e.message);
  });
  el.interceptBtn.addEventListener('click', () => {
    el.analysisOutput.textContent = 'hesaplanıyor...';
    api(`/analysis/intercept?playerId=${state.player}`)
      .then(resp => el.analysisOutput.textContent = JSON.stringify(resp, null, 2))
      .catch(e   => el.analysisOutput.textContent = 'error: ' + e.message);
  });
  el.clearEventsBtn.addEventListener('click', () => { el.eventsList.innerHTML = ''; });

  // Honor ?player=DARK from URL.
  const qp = new URLSearchParams(location.search).get('player');
  if (qp === 'DARK' || qp === 'LIGHT') {
    state.player = qp;
    el.playerSelect.value = qp;
    document.body.classList.remove('side-LIGHT', 'side-DARK');
    document.body.classList.add('side-' + qp);
  }
  el.routesBtn.disabled    = state.player !== 'LIGHT';
  el.interceptBtn.disabled = state.player !== 'DARK';

  loadMap().then(() => {
    connectSSE();
    refreshState();
    setInterval(refreshState, 5000);
    setInterval(updateCountdown, 1000);
  });
})();
