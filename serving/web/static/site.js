// Halfwave pages (D031). Everything here enhances HTML the server already rendered:
// the start-screen wave, the start-to-list transition, live filtering and sorting, and the
// project chart. With JavaScript off, every link and number still works.
(() => {
  "use strict";
  const $ = s => document.querySelector(s);
  const $$ = s => [...document.querySelectorAll(s)];
  const body = document.body;
  const ATT = "#d9622b", AD = "#4f5bd5";
  const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)").matches;

  // ---------- shared ----------
  const q = $("#q"), head = $("#head");
  const solid = () => head.classList.toggle("solid", body.dataset.view !== "start" || scrollY > 40);
  addEventListener("scroll", solid, { passive: true });
  addEventListener("keydown", ev => {
    if (ev.key === "/" && document.activeElement !== q && !ev.metaKey && !ev.ctrlKey) {
      ev.preventDefault(); q.focus(); q.select();
    }
  });

  const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const day = iso => new Date(iso + "T00:00:00Z");
  const isoOf = d => d.toISOString().slice(0, 10);
  const addDays = (s, n) => isoOf(new Date(day(s).getTime() + n * 864e5));
  const fmtDate = s => { const d = day(s); return d.getUTCDate() + " " + MONTHS[d.getUTCMonth()]; };
  const fmtDateY = s => fmtDate(s) + " " + day(s).getUTCFullYear();
  function compact(n) {
    if (n == null || Number.isNaN(n)) return "–";
    if (n === 0) return "0";
    const a = Math.abs(n), sign = n < 0 ? "−" : "";
    if (a >= 1e6) return sign + (a / 1e6).toFixed(a >= 1e7 ? 1 : 2).replace(/\.?0+$/, "") + "M";
    if (a >= 1e4) return sign + Math.round(a / 1e3) + "K";
    if (a >= 1e3) return sign + (a / 1e3).toFixed(1).replace(/\.0$/, "") + "K";
    if (a >= 100) return sign + Math.round(a);
    if (a >= 10) return sign + a.toFixed(1).replace(/\.0$/, "");
    return sign + a.toFixed(1);
  }
  function el(tag, attrs, ...kids) {
    const svg = tag.startsWith("svg:");
    const node = svg ? document.createElementNS("http://www.w3.org/2000/svg", tag.slice(4)) : document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v == null || v === false) continue;
      if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
      else node.setAttribute(k, v === true ? "" : v);
    }
    for (const kid of kids.flat()) if (kid != null && kid !== false) node.append(kid.nodeType ? kid : document.createTextNode(String(kid)));
    return node;
  }

  if ($("#wave")) startPage();
  if ($("#chart-data")) projectPage();

  // ---------- start screen and lists ----------
  function startPage() {
    const wave = halfWave($("#wave"), $("#hero"));
    const hero = $("#hero"), list = $("#list"), rowsBox = $("#rows"), empty = $("#empty");
    const rows = $$(".prow");
    const typeNames = Object.fromEntries($$(".controls [data-pick]").map(a => [a.dataset.pick, a.textContent]));
    const parse = search => {
      const p = new URLSearchParams(search);
      return { type: p.get("type") || "", sort: p.get("sort") || "stars", q: (p.get("q") || "").trim() };
    };
    let state = parse(location.search);
    wave.toggle(body.dataset.view === "start");

    function url(st) {
      const p = new URLSearchParams();
      if (st.type) p.set("type", st.type);
      if (st.sort !== "stars") p.set("sort", st.sort);
      if (st.q) p.set("q", st.q);
      const s = p.toString();
      return s ? "/?" + s : "/";
    }
    function sortRows(key) {
      const val = r => key === "name" ? r.dataset.name : (r.dataset[key] === "" ? null : parseFloat(r.dataset[key]));
      const ordered = rows.slice().sort((a, b) => {
        const x = val(a), y = val(b);
        if (key === "name") return x.localeCompare(y);
        if (x == null || y == null) return x == null && y == null ? a.dataset.name.localeCompare(b.dataset.name) : x == null ? 1 : -1;
        return y - x;
      });
      for (const r of ordered) rowsBox.insertBefore(r, empty);
    }
    function apply(st, how) {
      state = st;
      const type = st.type && st.type !== "all" ? st.type : "";
      const needle = st.q.toLowerCase();
      let shown = 0;
      for (const r of rows) {
        const ok = (!type || r.dataset.type === type) && (!needle || r.dataset.hay.includes(needle));
        r.hidden = !ok; shown += ok;
      }
      sortRows(st.sort);
      $("#title").textContent = st.q ? `Results for “${st.q}”` : type ? typeNames[type] : "Every tracked project";
      $("#count").textContent = `${shown} ${shown === 1 ? "project" : "projects"}`;
      empty.hidden = shown > 0;
      for (const h of $$(".held")) h.hidden = Boolean(st.q) || h.dataset.for !== (type || "all");
      for (const a of $$(".controls [data-pick]")) a.setAttribute("aria-current", String(a.dataset.pick === (type || "all")));
      for (const a of $$(".controls [data-sort]")) a.setAttribute("aria-current", String(a.dataset.sort === st.sort));
      if (how === "push") history.pushState(null, "", url(st));
      if (how === "replace") history.replaceState(null, "", url(st));
    }
    function showList(st, how) {
      if (body.dataset.view === "list") { apply(st, how); return; }
      const reveal = () => {
        hero.hidden = true; hero.classList.remove("leaving");
        list.hidden = false; list.classList.remove("entering"); void list.offsetWidth; list.classList.add("entering");
        body.dataset.view = "list"; body.dataset.font = "mixed";
        wave.toggle(false); solid(); scrollTo(0, 0);
        apply(st, how);
      };
      if (reduceMotion) { reveal(); return; }
      hero.classList.add("leaving");
      setTimeout(reveal, 260);
    }
    function showStart(how) {
      state = { type: "", sort: state.sort, q: "" };
      q.value = "";
      list.hidden = true; hero.hidden = false;
      body.dataset.view = "start"; body.dataset.font = "serif";
      wave.toggle(true); solid(); scrollTo(0, 0);
      if (how === "push") history.pushState(null, "", url(state));
    }

    document.addEventListener("click", ev => {
      if (ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.button !== 0) return;
      const pick = ev.target.closest("[data-pick]"), sort = ev.target.closest("[data-sort]");
      if (pick) { ev.preventDefault(); q.value = ""; showList({ type: pick.dataset.pick, sort: state.sort, q: "" }, "push"); }
      else if (sort) { ev.preventDefault(); apply({ ...state, sort: sort.dataset.sort }, "replace"); }
      else if (ev.target.closest("#home, [data-home]") && body.dataset.view === "list") { ev.preventDefault(); showStart("push"); }
    });
    q.addEventListener("input", () => {
      const v = q.value.trim();
      if (v) showList({ type: "all", sort: state.sort, q: v }, state.q ? "replace" : "push");
      else if (state.type && state.type !== "all") apply({ ...state, q: "" }, "replace");
      else showStart("replace");
    });
    q.addEventListener("keydown", ev => { if (ev.key === "Escape") { q.blur(); showStart("replace"); } });
    $("#search").addEventListener("submit", ev => {
      ev.preventDefault();
      const visible = rows.filter(r => !r.hidden);
      if (visible.length === 1) location.href = visible[0].href;
    });
    addEventListener("popstate", () => {
      const st = parse(location.search);
      q.value = st.q;
      if (st.type || st.q) showList(st, null); else showStart(null);
    });
  }

  // ---------- the half-wave ----------
  // A few hundred dashes on one arc of a sine wave, shading from attention orange to adoption
  // indigo, drifting left to right. Near the cursor they speed up along the wave, and while the
  // cursor moves they give a few pixels; once it settles they spring back and flow past it.
  function halfWave(cv, hero) {
    const ctx = cv.getContext("2d");
    let W = 0, H = 0, dpr = 1, base = 0, amp = 0, dashes = [], raf = 0, on = true, visible = true;
    const mouse = { x: -1e4, y: -1e4, act: 0 };
    const C0 = [217, 98, 43], C1 = [79, 91, 213];
    const mix = t => { const k = Math.max(0, Math.min(1, t)); return C0.map((c, i) => Math.round(c + (C1[i] - c) * k)); };
    const gauss = () => { let u = 0, v = 0; while (!u) u = Math.random(); while (!v) v = Math.random(); return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v); };
    function curve(t) {
      const x = -0.04 * W + t * 1.08 * W, y = base - amp * Math.sin(Math.PI * t);
      const dx = 1.08 * W, dy = -amp * Math.PI * Math.cos(Math.PI * t), l = Math.hypot(dx, dy);
      return [x, y, dx / l, dy / l];
    }
    function layout() {
      const r = hero.getBoundingClientRect(); if (!r.width || hero.hidden) return;
      dpr = Math.min(2, devicePixelRatio || 1); W = r.width; H = r.height;
      cv.width = Math.round(W * dpr); cv.height = Math.round(H * dpr);
      const sub = $("#sub").getBoundingClientRect(), h1 = $("#h1").getBoundingClientRect();
      if (W < 640) {  // phones: the headline spans the width, so the wave arcs above it instead
        base = h1.top - r.top - 8; amp = Math.max(28, base - 72);
      } else {
        base = sub.bottom - r.top + 34; amp = base - (h1.top - r.top) + 46;
      }
      const n = Math.round(Math.max(240, Math.min(760, W * 0.5)));
      dashes = Array.from({ length: n }, () => {
        const scatter = Math.random() < 0.16;
        return { t: Math.random() * 1.04 - 0.02, n: scatter ? (Math.random() - 0.75) * amp * 1.2 : gauss() * (W < 640 ? 9 : 22),
          len: 5 + Math.random() * 7, a: scatter ? 0.22 + Math.random() * 0.25 : 0.5 + Math.random() * 0.45,
          sp: (0.00005 + Math.random() * 0.00011) * (W < 640 ? 1.4 : 1), boost: 1, dx: 0, dy: 0, vx: 0, vy: 0,
          rot: (Math.random() - 0.5) * 0.5 };
      });
      draw(false);
    }
    function draw(step) {
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.clearRect(0, 0, W, H); ctx.lineCap = "round"; ctx.lineWidth = 2;
      for (const d of dashes) {
        if (step) { d.t += d.sp * d.boost; if (d.t > 1.02) d.t = -0.02; }
        const [cx, cy, tx, ty] = curve(d.t);
        let px = cx - ty * d.n, py = cy + tx * d.n;
        if (step) {
          const ex = px + d.dx - mouse.x, ey = py + d.dy - mouse.y, dist = Math.hypot(ex, ey);
          const k = dist < 160 ? 1 - dist / 160 : 0;  // speed-up, up to 3.4x under the cursor
          d.boost += (1 + 2.4 * k * k - d.boost) * 0.05;
          const kn = dist < 90 && dist > 0.1 ? 1 - dist / 90 : 0;  // nudge, only while moving
          if (kn && mouse.act > 0.01) { const f = kn * kn * 0.22 * mouse.act; d.vx += ex / dist * f; d.vy += ey / dist * f; }
          d.vx += -d.dx * 0.06; d.vy += -d.dy * 0.06; d.vx *= 0.82; d.vy *= 0.82; d.dx += d.vx; d.dy += d.vy;
        }
        px += d.dx; py += d.dy;
        const edge = Math.min(1, Math.max(0, d.t / 0.07), Math.max(0, (1 - d.t) / 0.07));
        const ang = Math.atan2(ty, tx) + d.rot + d.dx * 0.02, c = Math.cos(ang) * d.len / 2, s = Math.sin(ang) * d.len / 2;
        const [r, g, b] = mix(d.t);
        ctx.strokeStyle = `rgba(${r},${g},${b},${(d.a * edge).toFixed(3)})`;
        ctx.beginPath(); ctx.moveTo(px - c, py - s); ctx.lineTo(px + c, py + s); ctx.stroke();
      }
    }
    function loop() { mouse.act *= 0.9; draw(true); raf = requestAnimationFrame(loop); }
    function sync() {
      cancelAnimationFrame(raf); raf = 0;
      if (on && visible && !document.hidden && !reduceMotion) raf = requestAnimationFrame(loop);
      else if (on) draw(false);
    }
    addEventListener("pointermove", ev => {
      const r = cv.getBoundingClientRect(), nx = ev.clientX - r.left, ny = ev.clientY - r.top;
      if (mouse.x > -1e3) mouse.act = Math.min(1, mouse.act + Math.hypot(nx - mouse.x, ny - mouse.y) / 30);
      mouse.x = nx; mouse.y = ny;
    }, { passive: true });
    document.addEventListener("pointerleave", () => { mouse.x = mouse.y = -1e4; mouse.act = 0; });
    document.addEventListener("visibilitychange", sync);
    new IntersectionObserver(es => { visible = es[0].isIntersecting; sync(); }).observe(hero);
    new ResizeObserver(() => { layout(); sync(); }).observe(hero);
    document.fonts?.ready.then(() => { layout(); sync(); });
    return { toggle(v) { on = v; if (v) requestAnimationFrame(() => { layout(); sync(); }); else sync(); } };
  }

  // ---------- project chart ----------
  function projectPage() {
    const data = JSON.parse($("#chart-data").textContent);
    const box = $("#chart"), ctl = $("#chart-ctl"), legend = $("#legend"), note = $("#chart-note");
    // Stars lead (Manav, 2026-12-01); forks stay one click away and still drive the readings.
    const ATTN = [["stars", "Stars", "star"], ["fork", "Forks", "fork"]].filter(([k]) => data[k]);
    const st = { att: ATTN[0][0], proxy: data.proxies[0].key, range: 90, mode: "index" };
    const avg7 = v => v.map((_, i) => { let s = 0, n = 0; for (let j = Math.max(0, i - 6); j <= i; j++) if (v[j] != null) { s += v[j]; n++; } return n ? s / n : null; });
    const byDate = s => { const a = avg7(s.v), m = new Map(); s.v.forEach((v, i) => m.set(addDays(s.start, i), [v, a[i]])); return m; };
    const optRow = (label, opts, cur, pick) => el("div", { class: "ctl" }, el("span", { class: "mono" }, label),
      el("div", { class: "opts" }, opts.map(([v, t]) => el("button", { type: "button", "aria-pressed": String(cur === v), onclick: () => pick(v) }, t))));
    function niceTicks(lo, hi, n) {
      const step0 = (hi - lo || 1) / n, mag = 10 ** Math.floor(Math.log10(step0));
      const step = [1, 2, 2.5, 5, 10].map(m => m * mag).find(s => s >= step0);
      const t = []; for (let v = Math.ceil(lo / step) * step; v <= hi + 1e-9; v += step) t.push(+v.toFixed(10));
      return t;
    }
    function draw() {
      box.replaceChildren();
      const W = Math.max(300, box.clientWidth);
      const [aKey, aName, aOne] = ATTN.find(([k]) => k === st.att);
      const P = data.proxies.find(p => p.key === st.proxy), aS = data[st.proxy], fS = data[aKey];
      const fM = byDate(fS), aM = aS ? byDate(aS) : new Map();
      const end = [...fM.keys(), ...aM.keys()].sort().pop();
      const start = st.range ? addDays(end, -(st.range - 1)) : [fS.start, aS ? aS.start : fS.start].sort()[0];
      const dates = []; for (let d = start; d <= end; d = addDays(d, 1)) dates.push(d);
      const fv = dates.map(d => fM.get(d)?.[1] ?? null), av = dates.map(d => aM.get(d)?.[1] ?? null);
      // Both lines are indexed from the first day both have data, so they share one base.
      const ci = dates.findIndex((_, i) => fv[i] != null && av[i] != null);
      const fBase = ci < 0 ? null : fv[ci], aBase = ci < 0 ? null : av[ci];
      const canIndex = ci >= 0 && fBase >= 1 && aBase > 0;
      const mode = st.mode === "split" || !canIndex ? "split" : "index";
      if (mode === "index" && ci > 0) { dates.splice(0, ci); fv.splice(0, ci); av.splice(0, ci); }
      const H = mode === "index" ? 260 : 300, L = 46, R = 14, T = 12, B = 26, xb = H - B;
      const x = i => L + i * (W - L - R) / Math.max(1, dates.length - 1);
      const svg = el("svg:svg", { viewBox: `0 0 ${W} ${H}`, height: H, role: "img",
        "aria-label": `${data.name}: ${aName.toLowerCase()} and ${P.name} ${P.unit} per day, 7-day averages` });
      const panels = mode === "index"
        ? [{ top: T, bot: xb, series: [[fv.map(v => v == null ? null : v / fBase * 100), ATT], [av.map(v => v == null ? null : v / aBase * 100), AD]], fmt: v => Math.round(v) }]
        : [{ top: T, bot: xb / 2 - 8, series: [[fv, ATT]], fmt: compact, name: `${aName} / day` },
           { top: xb / 2 + 14, bot: xb, series: [[av, AD]], fmt: compact, name: `${P.name} ${P.unit} / day` }];
      for (const pn of panels) {
        const all = pn.series.flatMap(([s]) => s.filter(v => v != null));
        // Net stars can go below zero, so the separate view's floor is the lower of 0 and the data.
        let lo = Math.min(...all, mode === "index" ? 100 : 0), hi = Math.max(...all, mode === "index" ? 100 : 1);
        const pad = (hi - lo) * 0.08; if (mode === "index" || lo < 0) lo -= pad; hi += pad;
        const ticks = niceTicks(lo, hi, mode === "index" ? 4 : 2);
        lo = Math.min(lo, ticks[0]); hi = Math.max(hi, ticks[ticks.length - 1]);
        pn.y = v => pn.bot - (v - lo) / (hi - lo || 1) * (pn.bot - pn.top);
        for (const t of ticks) svg.append(
          el("svg:line", { x1: L, x2: W - R, y1: pn.y(t), y2: pn.y(t), stroke: t === 100 && mode === "index" ? "#c6c6ce" : "#ececf0" }),
          el("svg:text", { x: L - 8, y: pn.y(t) + 3.5, "text-anchor": "end" }, pn.fmt(t)));
        if (pn.name) svg.append(el("svg:text", { x: L + 4, y: pn.top + 8 }, pn.name.toUpperCase()));
        for (const [s, c] of pn.series) {
          let d = "", pen = false;
          s.forEach((v, i) => { if (v == null) { pen = false; return; } d += (pen ? "L" : "M") + x(i).toFixed(1) + " " + pn.y(v).toFixed(1); pen = true; });
          svg.append(el("svg:path", { d, fill: "none", stroke: c, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
          const li = s.map((v, i) => v == null ? -1 : i).filter(i => i >= 0).pop();
          if (li != null) svg.append(el("svg:circle", { cx: x(li), cy: pn.y(s[li]), r: 4, fill: c, stroke: "#fff", "stroke-width": 2 }));
        }
      }
      // Month starts first, then Mondays on short ranges, skipping any label within 48px of another.
      const placed = [];
      const tick = i => {
        if (placed.some(p => Math.abs(p - x(i)) < 48)) return;
        placed.push(x(i));
        svg.append(el("svg:line", { x1: x(i), x2: x(i), y1: xb, y2: xb + 4, stroke: "#c6c6ce" }),
          el("svg:text", { x: x(i), y: xb + 17, "text-anchor": "middle" }, fmtDate(dates[i])));
      };
      dates.forEach((d, i) => { if (d.endsWith("-01")) tick(i); });
      if (dates.length <= 45) dates.forEach((d, i) => { if (day(d).getUTCDay() === 1) tick(i); });
      const missA = new Set(fS.missing || []), missB = new Set(aS?.missing || []);
      let missedShown = false;
      dates.forEach((d, i) => { if (missA.has(d) || missB.has(d)) { missedShown = true; svg.append(el("svg:rect", { x: x(i) - 1.5, y: xb - 7, width: 3, height: 7, fill: "#9a9aa4" })); } });
      svg.append(el("svg:line", { x1: L, x2: W - R, y1: xb, y2: xb, stroke: "#d3d3d9" }));

      // hover: a crosshair that snaps to the nearest day, one tooltip for both series
      const cross = el("svg:line", { y1: T, y2: xb, stroke: "#16161a", "stroke-width": 1, opacity: 0 });
      const dots = panels.flatMap(pn => pn.series.map(([s, c]) => ({ pn, s, node: el("svg:circle", { r: 4, fill: c, stroke: "#fff", "stroke-width": 2, opacity: 0 }) })));
      const hit = el("svg:rect", { x: L, y: 0, width: W - L - R, height: H, fill: "transparent", tabindex: 0 });
      svg.append(cross, ...dots.map(d => d.node), hit);
      const tip = el("div", { class: "tip", hidden: true });
      const row = (c, name, v) => el("div", { class: "t-row" }, el("i", { class: "key-line", style: `background:${c}` }), el("span", {}, name), el("b", {}, compact(v)));
      let cur = dates.length - 1;
      function show(i) {
        cur = i = Math.max(0, Math.min(dates.length - 1, i));
        cross.setAttribute("x1", x(i)); cross.setAttribute("x2", x(i)); cross.setAttribute("opacity", .35);
        for (const d of dots) { const v = d.s[i]; d.node.setAttribute("opacity", v == null ? 0 : 1); if (v != null) { d.node.setAttribute("cx", x(i)); d.node.setAttribute("cy", d.pn.y(v)); } }
        tip.replaceChildren(el("div", { class: "t-date" }, fmtDateY(dates[i]) + " · 7-day avg"),
          row(ATT, `${aName} / day`, fM.get(dates[i])?.[1]), row(AD, `${P.name} / day`, aM.get(dates[i])?.[1]),
          ...[[missA, aOne], [missB, P.name]].filter(([s]) => s.has(dates[i]))
            .map(([, n]) => el("div", { class: "t-date", style: "margin:6px 0 0" }, `No ${n} data this day`)));
        tip.hidden = false;
        const tw = tip.offsetWidth, px = x(i);
        tip.style.left = Math.min(W - tw, Math.max(0, px + (px > W * 0.6 ? -tw - 14 : 14))) + "px";
        tip.style.top = "10px";
      }
      const hide = () => { tip.hidden = true; cross.setAttribute("opacity", 0); for (const d of dots) d.node.setAttribute("opacity", 0); };
      hit.addEventListener("pointermove", ev => { const r = svg.getBoundingClientRect(); show(Math.round(((ev.clientX - r.left) * W / r.width - L) / ((W - L - R) / Math.max(1, dates.length - 1)))); });
      hit.addEventListener("pointerleave", hide);
      hit.addEventListener("focus", () => show(cur));
      hit.addEventListener("blur", hide);
      hit.addEventListener("keydown", ev => {
        if (ev.key === "ArrowLeft" || ev.key === "ArrowRight") { ev.preventDefault(); show(cur + (ev.key === "ArrowRight" ? 1 : -1)); }
      });
      box.append(svg, tip);

      legend.replaceChildren(
        el("span", {}, el("i", { class: "key-line att" }), `${aName} per day · attention`),
        el("span", {}, el("i", { class: "key-line ad" }), `${P.name} ${P.unit} per day · adoption`),
        ...(missedShown ? [el("span", {}, el("i", { class: "miss" }), "Missed poll")] : []));
      const how = mode === "index"
        ? "Both lines are 7-day averages, indexed to 100 on the first day both have data. A line at 150 is half again its starting level."
        : canIndex ? "Both lines are 7-day averages, each on its own scale."
          : ci < 0 ? "The two lines don't overlap in this range, so each keeps its own scale."
            : `Under one ${aOne} a day is too few to index, so each line keeps its own scale. Both are 7-day averages.`;
      note.textContent = how + (aKey === "stars" ? ` Star history starts on ${fmtDateY(fS.start)}; the readings above use forks.` : "");
    }
    function paint() {
      ctl.replaceChildren(...[
        ATTN.length > 1 ? optRow("Attention", ATTN.map(([k, n]) => [k, n]), st.att, v => { st.att = v; paint(); }) : null,
        data.proxies.length > 1 ? optRow("Adoption", data.proxies.map(p => [p.key, p.name]), st.proxy, v => { st.proxy = v; paint(); }) : null,
        optRow("Range", [[30, "30d"], [90, "90d"], [0, "All"]], st.range, v => { st.range = v; paint(); }),
        optRow("View", [["index", "Indexed"], ["split", "Separate"]], st.mode, v => { st.mode = v; paint(); }),
      ].filter(Boolean));
      draw();
    }
    paint();
    let width = box.clientWidth;
    new ResizeObserver(() => { if (box.clientWidth !== width) { width = box.clientWidth; draw(); } }).observe(box);
  }
})();
