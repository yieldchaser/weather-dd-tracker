// Official ECMWF sub-seasonal weekly 2 m temperature charts, loaded live from
// the ECMWF OpenCharts API (keyless, CC BY 4.0; the API allows this origin
// via CORS). Nothing is stored in the repo and no pipeline step is involved:
// every view asks ECMWF for the newest run that has the chosen week.
//
//   AIFS-SUBS (experimental ML, 101 members, daily 00z) = aifs-extended-{anomaly,pdist}-2t
//   IFS extended-range ENS (physics, "EC46")          = extended-{anomaly,pdist}-2t
// Default view is the weekly mean anomaly (red = warmer than normal, blue =
// colder); the probability (pdist) views colour by probability, not warmth.
//
// Usage: mountEcmwfExtended(element, { projection: 'opencharts_north_america' })
(function () {
    const API = 'https://charts.ecmwf.int/opencharts-api/v1';
    const MODELS = [
        { id: 'aifs-extended-pdist-2t', anom: 'aifs-extended-anomaly-2t', label: 'AIFS-SUBS (ML, experimental)' },
        { id: 'extended-pdist-2t', anom: 'extended-anomaly-2t', label: 'IFS extended ENS (physics)' },
    ];
    const OUTCOMES = [
        { q: 'anom', label: 'Warm / cold vs normal', anom: true, hint: 'weekly mean 2 m temperature vs the model\'s own normal for the time of year (°C)' },
        { q: '1:3', label: 'Colder third', cold: true, base: 33, hint: 'chance the week lands in the coldest third of weeks for the time of year' },
        { q: '3:3', label: 'Warmer third', cold: false, base: 33, hint: 'chance the week lands in the warmest third of weeks for the time of year' },
        { q: '1:10', label: 'Coldest 10%', cold: true, base: 10, hint: 'chance of a week in the coldest 10% for the time of year' },
        { q: '10:10', label: 'Warmest 10%', cold: false, base: 10, hint: 'chance of a week in the warmest 10% for the time of year' },
    ];
    const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const H = 3600e3;
    const fmt = t => { const d = new Date(t); return `${['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'][d.getUTCDay()]} ${d.getUTCDate()} ${MON[d.getUTCMonth()]}`; };
    const schemaCache = {}, chartCache = {};
    const sleep = ms => new Promise(res => setTimeout(res, ms));

    async function getJSON(url) {
        let r;
        // ECMWF answers 429 "Too many requests" to bursts: wait and retry twice.
        for (let i = 0; ; i++) {
            r = await fetch(url);
            if (r.status !== 429 || i >= 2) break;
            await sleep(3000 * (i + 1));
        }
        let j = null;
        try { j = await r.json(); } catch (e) { /* non-JSON error page */ }
        if (!r.ok) throw new Error((j && JSON.stringify(j).slice(0, 200)) || ('HTTP ' + r.status));
        return j;
    }

    async function schema(product) {
        if (!schemaCache[product]) {
            schemaCache[product] = getJSON(`${API}/schema/?package=openchart&product=${product}`).then(s => {
                const path = Object.keys(s.paths).find(k => k.startsWith('/products/'));
                const ps = {};
                (s.paths[path].get.parameters || []).forEach(p => { ps[p.name] = p.schema.enum || []; });
                return {
                    bases: (ps.base_time || []).slice().sort().reverse(),
                    steps: (ps.step || []).map(Number),
                    valids: (ps.valid_time || []).slice().sort(),
                };
            }).catch(e => { delete schemaCache[product]; throw e; });
        }
        return schemaCache[product];
    }

    // Week-ending valid times (ECMWF weeks run Monday to Monday) reachable from
    // the newest run, in order. These are the weeks offered as pills.
    function weeksFor(sc) {
        const base = Date.parse(sc.bases[0]);
        return sc.valids.filter(v => {
            const step = (Date.parse(v) - base) / H;
            return step >= 168 && sc.steps.includes(step);
        });
    }

    // Newest run that already has this week (a run is listed before all its
    // steps are drawn, so fall back up to two runs).
    function chart(product, valid, projection, q) {
        const k = [product, valid, projection, q].join('|');
        if (!chartCache[k]) chartCache[k] = chartUncached(product, valid, projection, q).catch(e => { delete chartCache[k]; throw e; });
        return chartCache[k];
    }

    async function chartUncached(product, valid, projection, q) {
        const sc = await schema(product);
        let last = null;
        for (const base of sc.bases.slice(0, 3)) {
            const step = (Date.parse(valid) - Date.parse(base)) / H;
            if (!sc.steps.includes(step)) continue;
            const qs = new URLSearchParams({ base_time: base, valid_time: valid, projection, format: 'png' });
            if (q !== 'anom') qs.set('quantile', q);
            try {
                const j = await getJSON(`${API}/products/${product}/?${qs}`);
                const href = j && j.data && j.data.link && j.data.link.href;
                if (!href || !href.startsWith('https://')) throw new Error('no image link');
                return { href, base, desc: (j.data.attributes || {}).description || '' };
            } catch (e) {
                last = e;
                if (!/not available/i.test(String(e.message))) throw e;
            }
        }
        throw last || new Error('this week is not in the last three runs');
    }

    window.mountEcmwfExtended = function (el, opts) {
        if (!el) return;
        const projection = (opts && opts.projection) || 'opencharts_north_america';
        const key = 'ecmwf_ext2_' + projection;   // v2: default view became the anomaly map
        let st = { model: MODELS[0].id, q: 'anom', valid: null };
        try { st = Object.assign(st, JSON.parse(localStorage.getItem(key) || '{}')); } catch (e) { }
        if (!MODELS.some(m => m.id === st.model)) st.model = MODELS[0].id;
        if (!OUTCOMES.some(o => o.q === st.q)) st.q = 'anom';
        el.innerHTML = `
            <div class="ece-ctl" style="display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin-bottom:6px;"></div>
            <div class="ece-wk" style="display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin-bottom:8px;"></div>
            <div class="ece-cap" style="font-size:0.78rem;color:#c5c6c7;margin-bottom:6px;min-height:1.1em;"></div>
            <div class="ece-box" style="background:#fff;border-radius:4px;text-align:center;min-height:120px;display:none;"><img class="ece-img" alt="" style="max-width:100%;max-height:680px;width:auto;height:auto;display:none;border-radius:4px;"></div>
            <div class="ece-msg" style="font-size:0.8rem;color:#c5c6c7;padding:10px 0;display:none;"></div>`;
        const ctl = el.querySelector('.ece-ctl'), wk = el.querySelector('.ece-wk'), cap = el.querySelector('.ece-cap'),
              img = el.querySelector('.ece-img'), msg = el.querySelector('.ece-msg'), box = el.querySelector('.ece-box');
        const pill = (txt, on, title) => `<button type="button" class="ece-pill" title="${title || ''}" style="cursor:pointer;font-size:0.75rem;padding:4px 9px;border-radius:12px;border:1px solid ${on ? '#66fcf1' : '#45525e'};background:${on ? 'rgba(102,252,241,0.15)' : 'transparent'};color:${on ? '#fff' : '#c5c6c7'};">${txt}</button>`;
        let token = 0, playing = false, timer = null;
        const stop = () => { playing = false; clearTimeout(timer); timer = null; };
        const save = () => { try { localStorage.setItem(key, JSON.stringify(st)); } catch (e) { } };
        const fail = (why) => {
            stop();
            const p0 = wk.querySelector('.ece-pill');
            if (p0 && /Pause/.test(p0.textContent)) p0.textContent = '▶ Play weeks';
            img.style.display = 'none';
            box.style.display = 'none';
            msg.style.display = 'block';
            msg.innerHTML = `ECMWF chart not available right now (${String(why).slice(0, 140)}). It is on <a href="https://charts.ecmwf.int/?query=extended" target="_blank" rel="noopener" style="color:#66fcf1;">charts.ecmwf.int</a>.`;
        };

        async function render() {
            const my = ++token;
            ctl.innerHTML = MODELS.map(m => pill(m.label, m.id === st.model)).join('') + '<span style="width:12px"></span>' +
                OUTCOMES.map(o => pill(o.label, o.q === st.q, o.hint)).join('');
            ctl.querySelectorAll('.ece-pill').forEach((b, i) => b.onclick = () => {
                stop();
                if (i < MODELS.length) st.model = MODELS[i].id; else st.q = OUTCOMES[i - MODELS.length].q;
                save(); render();
            });
            const o = OUTCOMES.find(x => x.q === st.q), m = MODELS.find(x => x.id === st.model);
            const product = o.anom ? m.anom : m.id;
            let weeks;
            try { weeks = weeksFor(await schema(product)); } catch (e) { if (my === token) { wk.innerHTML = ''; fail(e.message); } return; }
            if (my !== token) return;
            if (!weeks.length) { wk.innerHTML = ''; fail('no forecast weeks listed'); return; }
            if (!weeks.includes(st.valid)) st.valid = weeks[0];
            wk.innerHTML = pill(playing ? '❚❚ Pause' : '▶ Play weeks', playing, 'Step through weeks 1-6 like an animation') +
                weeks.map((v, i) => pill(`Wk ${i + 1}: ${fmt(Date.parse(v) - 7 * 24 * H)}-${fmt(v)}`, v === st.valid)).join('');
            wk.querySelectorAll('.ece-pill').forEach((b, i) => b.onclick = () => {
                if (i === 0) { if (playing) stop(); else playing = true; render(); return; }
                stop(); st.valid = weeks[i - 1]; save(); render();
            });
            const next = weeks[(weeks.indexOf(st.valid) + 1) % weeks.length];
            cap.textContent = 'Loading from ECMWF…';
            msg.style.display = 'none';
            try {
                const c = await chart(product, st.valid, projection, st.q);
                if (my !== token) return;
                img.onload = () => {
                    if (my !== token) return;
                    box.style.display = 'block';
                    img.style.display = 'inline-block';
                    if (playing) {
                        // warm the next frame (cached, so the step reuses it), then advance;
                        // 4 s per week keeps well under ECMWF's request rate limit
                        chart(product, next, projection, st.q).then(n => { new Image().src = n.href; }).catch(() => { });
                        timer = setTimeout(() => { if (playing && my === token) { st.valid = next; render(); } }, 4000);
                    }
                };
                img.onerror = () => { if (my === token) fail('image did not load'); };
                img.alt = `${m.label}: ${o.label}, week ending ${st.valid.slice(0, 10)}`;
                img.src = c.href;
                const b = new Date(c.base);
                const read = o.anom
                    ? `<b><span style="color:#ff6b4a;">Red = warmer than normal</span></b> (less heating demand) · <b><span style="color:#5ab8ff;">blue = colder than normal</span></b> (more heating demand) · white = near normal (±1 °C) · dashed line = signal significant`
                    : o.cold
                    ? `<b style="color:#ffb15c;">Red/orange = cold likely</b> (more heating demand); purple = cold unlikely; ${o.base}% = no signal`
                    : `<b style="color:#ffb15c;">Red/orange = warm likely</b> (less heating demand); purple = warm unlikely; ${o.base}% = no signal`;
                cap.innerHTML = `<b>${m.label}</b> · ${o.label}: ${o.hint}<br>${read} · run ${fmt(b)} ${String(b.getUTCHours()).padStart(2, '0')}z · ` +
                    `<span style="color:#8a949e;">© ${b.getUTCFullYear()} ECMWF, <a href="https://creativecommons.org/licenses/by/4.0/" target="_blank" rel="noopener" style="color:#8a949e;">CC BY 4.0</a>, shown unmodified</span>`;
            } catch (e) {
                if (my === token) { cap.textContent = ''; fail(e.message); }
            }
        }
        render();
    };
})();
