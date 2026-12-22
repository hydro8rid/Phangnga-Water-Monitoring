'use strict';
/* จังหวัดพังงา: ตัวแปลงข้อมูล (adapter) + ระบบ 2 ภาษา
   หน้าเว็บใช้โค้ดแสดงผลชุดเดียวกับ Water-Monitoring (app.js) โดยประกอบข้อมูลในเบราว์เซอร์จาก
   1) ระบบโทรมาตร กรมชลประทาน telerid.rid.go.th (WebSocket สาธารณะ) เลือกทุกสถานีที่ช่อง province เป็นพังงา โดยไม่กำหนดรายชื่อไว้ล่วงหน้า
   2) ชุดข้อมูลของ Water-Monitoring (hydro8rid.github.io) เลือกทุกสถานีที่ province เป็นพังงา (ย้อนหลัง 15 วัน)
   ถ้าเชื่อมต่อไม่ได้ จะใช้ข้อมูลตัวอย่างที่บันทึกไว้ (PHANGNGA_SNAP) และแจ้งบนหน้าเว็บ */
let LANG = (() => { try { return localStorage.getItem('phangnga-lang') === 'en' ? 'en' : 'th'; } catch { return 'th'; } })();
let LOC = LANG === 'en' ? 'en-GB' : 'th-TH';
const PHANGNGA = (() => {
  const WMB = 'https://hydro8rid.github.io/Water-Monitoring/data/';
  const WSB = 'wss://telerid.rid.go.th/ws/';
  const isPN = p => /พังงา/.test(String(p || ''));
  const BASIN = 'จังหวัดพังงา', NEAR = 300;
  const STEP = 900e3, H = 3600e3, DAY = 864e5;
  const TSRC = 'ระบบโทรมาตร กรมชลประทาน (telerid)';
  const AMP_EN = { 'เมืองพังงา': 'Mueang Phang Nga', 'เมือง': 'Mueang Phang Nga', 'เกาะยาว': 'Ko Yao', 'กะปง': 'Kapong', 'ตะกั่วทุ่ง': 'Takua Thung', 'ตะกั่วป่า': 'Takua Pa', 'คุระบุรี': 'Khura Buri', 'ทับปุด': 'Thap Put', 'ท้ายเหมือง': 'Thai Mueang' };
  let DATA = null, RAW = null, BUILT = 0, WMSER = {};
  const SS_KEY = 'phangnga-raw-v1', REFRESH = 9.5 * 60e3;

  // ------------------------------------------------------------ การดึงข้อมูล
  function wsGet(path, ms = 25000) {
    return new Promise((res, rej) => {
      let w; try { w = new WebSocket(WSB + path); } catch (e) { rej(e); return; }
      const to = setTimeout(() => { try { w.close(); } catch { } rej(new Error('timeout')); }, ms);
      w.onmessage = e => { clearTimeout(to); try { w.close(); } catch { } try { const m = JSON.parse(e.data); res(typeof m.message === 'string' ? JSON.parse(m.message) : m.message); } catch (er) { rej(er); } };
      w.onerror = () => { clearTimeout(to); rej(new Error('WebSocket error')); };
    });
  }
  async function fj(u) { const r = await fetch(u + (u.includes('?') ? '&' : '?') + 'v=' + Date.now(), { cache: 'no-store' }); if (!r.ok) throw new Error(`HTTP ${r.status}`); return r.json(); }
  async function pool(items, n, fn) { const q = items.slice(); await Promise.all(Array.from({ length: n }, async () => { while (q.length) await fn(q.shift()); })); }
  const num = v => { if (v == null || v === '' || v === '-') return null; const x = +v; return isNaN(x) || x <= -9 ? null : Math.round(x * 1000) / 1000; };
  const slim = d => ({ code: d.code, name: d.name, tambon: d.tambon, amphur: d.amphur, province: d.province, x: d.location && d.location.x, y: d.location && d.location.y,
    wl: !!(d.measure && d.measure.wl), r: !!(d.measure && d.measure.r), warn: num(d.water_level_warning), crit: num(d.water_level_critical) });
  // กล้อง CCTV ของสถานีใน telerid: {path, unixtime} ภาพเปิดได้ทาง https โดยไม่ต้องลงชื่อเข้าใช้
  const CAMB = 'https://telerid.rid.go.th/restapi/main/camera/';
  const camOf = c => Object.values(c || {}).filter(x => x && /^[\w\/.-]+$/.test(x.path || '') && !x.path.includes('..')).map(x => [x.path.replace(/^\/+/, ''), +x.unixtime || null]);
  const slimG = v => { v = v || {}; const w = (v.water_level_graph || {})['0'], r = v.rain_graph;
    return { w: w && w.time ? [w.time, w.value.map(num)] : null, r: r && r.time ? [r.time, r.value.map(num)] : null, c: camOf(v.cctv) }; };
  async function fetchTele() {
    const init = await wsGet('public/', 40000);
    const all = (init && init.data) || {}; const tele = {};
    if (!Object.keys(all).length) throw new Error('no stations');
    Object.keys(all).forEach(id => { if (isPN(all[id].province)) tele[id] = slim(all[id]); });
    const graphs = {};
    await pool(Object.keys(tele), 6, async id => { try { graphs[id] = slimG((await wsGet('station/' + id + '/')).values); } catch { } });
    return { tele, graphs };
  }
  async function fetchWM() {
    const [meta, st, r15] = await Promise.all([fj(WMB + 'meta.json'), fj(WMB + 'stations.json'), fj(WMB + 'rain15.json').catch(() => null)]);
    return { meta: { generated_at: meta.generated_at, data_time: meta.data_time }, stations: st.stations.filter(s => isPN(s.province)),
      rain15: r15 && { end: r15.end, step: r15.step, n: r15.n, stations: r15.stations.filter(s => st.stations.some(x => x.code === s.code && isPN(x.province))) } };
  }
  // ชุดข้อมูลตัวอย่าง: กราฟเก็บแบบย่อ "t0|ผลต่าง,..." (g<n> = ช่วงที่ขาด, n = ไม่มีค่า, x*k = ซ้ำ k ครั้ง)
  function decG(s, scale) {
    if (!s || !/^\d/.test(s)) return null;
    const [t0, body] = s.split('|'); let t = +t0, prev = 0, first = true; const ts = [], vs = [];
    body.split(',').forEach(tok => { let n = 1; if (tok.includes('*')) { [tok, n] = tok.split('*'); n = +n; }
      for (let i = 0; i < n; i++) { if (tok[0] === 'g') { t += 900 * +tok.slice(1); continue; } if (!first) t += 900; first = false;
        if (tok === 'n') { ts.push(t); vs.push(null); continue; } prev += +tok; ts.push(t); vs.push(Math.round(prev) / scale); } });
    return [ts, vs];
  }
  let SNAP = null;
  function snapData() {
    const S = window.PHANGNGA_SNAP; if (!S) return null; if (SNAP) return SNAP;
    const graphs = {}; Object.entries(S.genc || {}).forEach(([id, g]) => { graphs[id] = { w: decG(g.w, 100), r: decG(g.r, 10) }; });
    return (SNAP = { ...S, graphs });
  }
  async function refresh() {
    if (DATA && Date.now() - BUILT < REFRESH) return;
    let raw = null;
    if (!DATA) { try { const c = JSON.parse(sessionStorage.getItem(SS_KEY) || 'null'); if (c && Date.now() - c.at < REFRESH) raw = c; } catch { } }
    if (!raw) {
      const snap = snapData();
      const [t, w] = await Promise.allSettled([fetchTele(), fetchWM()]);
      raw = { at: Date.now(), live: { tele: t.status === 'fulfilled', wm: w.status === 'fulfilled' } };
      if (t.status === 'fulfilled') Object.assign(raw, t.value); else if (RAW && RAW.live.tele) { raw.tele = RAW.tele; raw.graphs = RAW.graphs; raw.live.tele = true; raw.teleAt = RAW.teleAt || RAW.at; } else if (snap) { raw.tele = snap.tele; raw.graphs = snap.graphs; raw.teleAt = snap.at; }
      if (w.status === 'fulfilled') raw.wm = w.value; else if (RAW && RAW.live.wm) { raw.wm = RAW.wm; raw.live.wm = true; } else if (snap) raw.wm = snap.wm;
      if (!raw.tele && !raw.wm) throw new Error('เชื่อมต่อแหล่งข้อมูลไม่ได้');
      if (!raw.live.tele && !raw.live.wm && snap) raw.at = snap.at;   // ใช้ข้อมูลตัวอย่างทั้งหมด: อ้างอิงเวลาของชุดตัวอย่าง
      if (raw.live.tele || raw.live.wm) { WMSER = {}; try { sessionStorage.setItem(SS_KEY, JSON.stringify(raw)); } catch { } }
    }
    RAW = raw; DATA = build(raw); BUILT = Date.now();
  }

  // ------------------------------------------------------------ แปลงเป็นรูปแบบข้อมูลของ Water-Monitoring
  const r1 = v => v == null ? null : Math.round(v * 10) / 10, r3 = v => v == null ? null : Math.round(v * 1000) / 1000;
  const day0 = t => Math.floor((t + 7 * H) / DAY) * DAY - 7 * H;   // 00:00 น. เวลาประเทศไทยของวันที่ t
  function rainStats(pts, T) {
    const sum = (a, b) => { let s = 0, n = 0; for (const [t, v] of pts) if (t > a && t <= b && v != null) { s += v; n++; } return [s, n]; };
    const S = w => r1(sum(T - w, T)[0]);
    const D0 = day0(T), D07 = T >= D0 + 7 * H ? D0 + 7 * H : D0 - 17 * H;
    const day = [], cov = [];
    for (let k = 0; k < 7; k++) { const [s, n] = sum(D0 - (k + 1) * DAY, D0 - k * DAY); const c = Math.round(n / 96 * 100); day.push(n ? r1(s) : null); cov.push(n ? c : null); }
    const [s00, n00] = sum(D0, T), exp00 = Math.max(1, Math.round((T - D0) / STEP));
    return { r15: S(STEP), r1h: S(H), r3h: S(3 * H), r6h: S(6 * H), r12h: S(12 * H), r24h: S(24 * H), r07: r1(sum(D07, T)[0]), r00: r1(s00), r00_cov: Math.min(100, Math.round(n00 / exp00 * 100)), day, day_cov: cov };
  }
  const offOf = (t, now, never) => t == null ? (never ? { k: 'lost', t: null } : null) : now - t > 24 * H ? { k: 'lost', t } : now - t > 3 * H ? { k: 'stale', t } : null;
  // ตรวจคุณภาพข้อมูลโทรมาตร: ตัดค่าที่เปลี่ยนแปลงผิดธรรมชาติ
  // ระดับน้ำ: เปลี่ยนเกิน 0.5 ม. ต่อ 15 นาที เทียบกับค่าที่ผ่านการตรวจก่อนหน้า = ค่าผิดปกติ (เช่น ค่ากระโดดขึ้นแล้วกลับทันที)
  //   ถ้าค่าระดับใหม่คงที่ต่อเนื่อง 4 ค่า (1 ชม.) ถือว่าเป็นระดับจริง (เช่น ปรับตั้งเครื่องวัด) และยอมรับ
  // ฝน: เกิน 60 มม. ใน 15 นาที (240 มม./ชม.) = ค่าผิดปกติ
  const QC_WL = 0.5, QC_RAIN = 60;
  function qcWL(pts, qc) {
    let last = null, pend = [];
    const out = pts.map(p => [p[0], p[1]]);
    out.forEach((p, i) => {
      if (p[1] == null) return;
      if (!last) { last = p; return; }
      const allow = QC_WL * Math.max(1, (p[0] - last[0]) / STEP);
      if (Math.abs(p[1] - last[1]) <= allow) { pend.forEach(x => { qc.push([x[0], x[1], 'wl']); out[x[2]][1] = null; }); pend = []; last = p; return; }
      pend.push([p[0], p[1], i]);
      const vs = pend.map(x => x[1]);
      if (pend.length >= 4 && Math.max(...vs) - Math.min(...vs) <= QC_WL) { last = [p[0], p[1]]; pend = []; }
    });
    pend.forEach(x => { qc.push([x[0], x[1], 'wl']); out[x[2]][1] = null; });
    return out;
  }
  const qcRain = (pts, qc) => pts.map(p => { if (p[1] != null && (p[1] < 0 || p[1] > QC_RAIN)) { qc.push([p[0], p[1], 'rain']); return [p[0], null]; } return p; });
  function teleStation(id, t, g, now) {
    const dist = String(t.amphur || '').replace(/^อ(ำเภอ|\.)\s*/, '');
    const s = { code: t.code, tid: id, tele: true, name: t.name, river: null, location: null, subdistrict: t.tambon || null, district: dist || null, province: t.province || null,
      basin: BASIN, subbasin: 'พื้นที่ อ.' + dist, lat: t.y, lon: t.x, has_wl: t.wl, has_rain: t.r,
      watch_level: t.wl ? t.warn : null, flood_level: t.wl ? t.crit : null, bank_level: null,
      threshold_note: t.wl ? 'เกณฑ์เฝ้าระวัง (สีเหลือง) และเกณฑ์สีแดง ใช้ค่าเกณฑ์เตือนภัยและเกณฑ์วิกฤตที่ตั้งไว้ในระบบโทรมาตร telerid.rid.go.th สถานีนี้ยังไม่มีค่าระดับตลิ่งในระบบ' : null,
      wl_src: t.wl ? TSRC : null, rain_src: t.r ? TSRC : null, rating: null, q: null, q_source: null, q_pct: null, to_bank: null };
    // เกณฑ์ใน telerid สลับกัน (ค่าเตือนภัยสูงกว่าค่าวิกฤต เช่น TP2): ใช้ค่าต่ำเป็นเฝ้าระวัง ค่าสูงเป็นเกณฑ์สีแดง และแจ้งไว้ในหมายเหตุ
    if (s.watch_level != null && s.flood_level != null && s.watch_level > s.flood_level) { [s.watch_level, s.flood_level] = [s.flood_level, s.watch_level]; s.threshold_note = 'ในระบบ telerid ค่าเตือนภัยสูงกว่าค่าวิกฤต เว็บนี้จึงสลับค่าให้ค่าต่ำเป็นเกณฑ์เฝ้าระวัง ควรตรวจสอบค่าในระบบต้นทาง'; }
    const qc = [];
    const wl = qcWL(g && g.w ? g.w[0].map((tt, i) => [tt * 1000, g.w[1][i]]) : [], qc);
    const rn = qcRain(g && g.r ? g.r[0].map((tt, i) => [tt * 1000, g.r[1][i]]) : [], qc);
    s._wl = wl; s._rain = rn; s._qc = qc;
    if (s.has_wl) {
      const good = wl.filter(p => p[1] != null), last = good[good.length - 1];
      s.wl_last = last ? r3(last[1]) : null; s.wl_time = last ? last[0] : null;
      s.off_wl = offOf(s.wl_time, now, true);
      s.stale = !!(s.off_wl && s.wl_time);
      s.wl = s.off_wl ? null : s.wl_last;
      const at = tt => { let best = null; for (const p of good) if (Math.abs(p[0] - tt) <= 20 * 60e3 && (!best || Math.abs(p[0] - tt) < Math.abs(best[0] - tt))) best = p; return best ? best[1] : null; };
      const dd = h => s.wl == null ? null : (v => v == null ? null : r3(s.wl - v))(at(s.wl_time - h * H));
      s.d1h = dd(1); s.d3h = dd(3); s.d24h = dd(24);
      s.trend = s.d1h == null ? null : Math.abs(s.d1h) <= 0.02 ? 'steady' : s.d1h > 0 ? 'up' : 'down';
      const w24 = good.filter(p => s.wl_time && p[0] > s.wl_time - 24 * H).map(p => p[1]);
      s.wl_max24 = w24.length ? r3(Math.max(...w24)) : null;
      s.status = s.wl == null ? 'nodata' : s.flood_level != null && s.wl >= s.flood_level ? 'flood' : s.watch_level != null && s.wl >= s.watch_level ? 'watch' : 'normal';
    } else { s.status = 'nodata'; s.wl = null; s.off_wl = null; }
    if (s.has_rain) {
      const lastR = rn.length ? rn[rn.length - 1][0] : null;
      s.rain_time = lastR; s.off_rain = offOf(lastR, now, true);
      s.rain = s.off_rain ? null : rainStats(rn, lastR);
    } else { s.rain = null; s.off_rain = null; }
    return s;
  }
  const order = c => { const m = String(c).match(/^(\D*)(\d+)/); return m ? [m[1], +m[2]] : [String(c), 0]; };
  function build(raw) {
    const now = raw.teleAt || raw.at, out = [];
    const wm = raw.wm || { stations: [] };
    (wm.stations || []).forEach(s => out.push({ ...s, basin: BASIN, wm: true }));
    // สถานีโทรมาตร telerid
    const tl = [];
    const inWM = new Set(out.map(s => s.code));   // รหัสซ้ำกัน: ใช้ชุด Water-Monitoring ซึ่งมีระดับตลิ่งและย้อนหลัง 15 วัน
    if (raw.tele) Object.keys(raw.tele).forEach(id => { const t = raw.tele[id]; if (t && !inWM.has(t.code)) tl.push(teleStation(id, t, (raw.graphs || {})[id], now)); });
    // สถานีที่ไม่มีข้อมูลเข้ามาใน 24 ชม. ขึ้นสถานะขาดการติดต่อ ยกเว้นสถานีที่ซ้ำจุดกัน (ห่างกันไม่เกิน NEAR เมตร):
    // ซ่อนสถานี/ตัววัดที่ไม่มีข้อมูล และกลับมาแสดงเองเมื่อมีข้อมูลเข้ามา
    const all = [...out, ...tl], dist = (a, b) => Math.hypot((a.lat - b.lat) * 111000, (a.lon - b.lon) * 111000 * Math.cos(a.lat * Math.PI / 180));
    const dup = new Set(all.filter(a => all.some(b => b !== a && dist(a, b) <= NEAR)));
    const gone = t => t == null || now - t > 24 * H;
    const keep = s => {
      if (!dup.has(s)) return true;
      if (s.has_wl && gone(s.wl_time)) { s.has_wl = false; s.off_wl = null; s.status = 'nodata'; s.wl = null; }
      if (s.has_rain && gone(s.rain_time)) { s.has_rain = false; s.off_rain = null; s.rain = null; }
      return s.has_wl || s.has_rain;
    };
    // กล้อง CCTV: ผูกกับทุกสถานีที่อยู่จุดเดียวกัน ภาพเก่ากว่า 24 ชม. ไม่แสดง เพื่อไม่ให้เข้าใจผิดว่าเป็นสภาพปัจจุบัน
    const cams = []; tl.forEach(s => (((raw.graphs || {})[s.tid] || {}).c || []).forEach(([p, t]) => cams.push({ code: s.code, name: s.name, district: s.district, lat: s.lat, lon: s.lon, t: t ? t * 1000 : null, live: !!t && now - t * 1000 <= 24 * H, url: CAMB + p + '?t=' + raw.at })));
    [out, tl].forEach(l => { const k = l.filter(keep); l.length = 0; l.push(...k); });
    tl.sort((a, b) => { const x = order(a.code), y = order(b.code); return x[0].localeCompare(y[0]) || x[1] - y[1]; });
    out.push(...tl);
    out.forEach(s => { s.cams = cams.filter(c => c.code === s.code || dist(c, s) <= NEAR); }); cams.forEach(c => { c.at = out.filter(s => s.cams.includes(c)).map(s => s.code); });
    const ST = out.filter(s => !s.map_only);
    // กลุ่ม: สถานี Water-Monitoring ตามลำน้ำ + สถานีโทรมาตรตามอำเภอ
    const groups = [...new Set(out.filter(s => s.wm).map(s => s.subbasin))].map(n => [n, out.filter(s => s.wm && s.subbasin === n).map(s => s.code)]);
    [...new Set(tl.map(s => s.subbasin))].forEach(n => groups.push([n, tl.filter(s => s.subbasin === n).map(s => s.code)]));
    const by = Object.fromEntries(out.map(s => [s.code, s]));
    const RK = { flood: 3, watch: 2, normal: 1, nodata: 0 };
    const subs = groups.map(([name, codes], i) => {
      const rows = codes.map(c => by[c]), wl = rows.filter(s => s.has_wl);
      const counts = { flood: 0, watch: 0, normal: 0, nodata: 0 }; wl.forEach(s => counts[s.status]++);
      const live = wl.filter(s => s.status !== 'nodata');
      const status = live.length ? live.reduce((m, s) => RK[s.status] > RK[m] ? s.status : m, 'normal') : 'nodata';
      const worst = live.slice().sort((a, b) => RK[b.status] - RK[a.status] || ((b.wl - (b.watch_level ?? b.wl)) - (a.wl - (a.watch_level ?? a.wl))))[0];
      const r24 = rows.filter(s => s.rain && s.rain.r24h != null).map(s => s.rain.r24h);
      const al = live.filter(s => s.status === 'flood' || s.status === 'watch');
      const summary = !wl.length ? `สถานีวัดฝนอย่างเดียว (${rows.length} สถานี)`
        : !live.length ? 'ไม่มีข้อมูลระดับน้ำปัจจุบัน'
          : al.length ? `ระดับน้ำถึงเกณฑ์ ${al.length} สถานี: ${al.map(s => s.code).join(', ')}`
            : `ระดับน้ำปกติทุกสถานีที่มีข้อมูล (${live.length} สถานี)`;
      return { name, river: null, stations: codes, status, counts, rising: live.filter(s => s.trend === 'up').length, falling: live.filter(s => s.trend === 'down').length,
        worst: worst ? worst.code : null, rain24_max: r24.length ? Math.max(...r24) : null, summary, order: i };
    });
    const counts = { flood: 0, watch: 0, normal: 0, nodata: 0 }; ST.filter(s => s.has_wl).forEach(s => counts[s.status]++);
    const bc = { ...counts };
    const off_counts = { stale: 0, lost: 0, maint: 0 }; ST.forEach(s => { const o = s.off_wl || s.off_rain; if (o) off_counts[o.k]++; });
    const times = ST.flatMap(s => [s.wl != null ? s.wl_time : null, s.rain ? s.rain_time : null]).filter(Boolean);
    const data_time = times.length ? Math.min(Math.max(...times), raw.at) : null;
    const live = raw.live || {};
    const noTele = !live.tele && !raw.tele ? 'สถานีของระบบ telerid จึงยังไม่แสดง · ' : '';
    const snapNote = !live.tele || !live.wm ? `ขณะนี้เชื่อมต่อแหล่งข้อมูลสด${!live.tele && !live.wm ? 'ไม่ได้' : !live.tele ? ' telerid ไม่ได้' : ' Water-Monitoring ไม่ได้'} จึงแสดงข้อมูลตัวอย่างที่บันทึกไว้${window.PHANGNGA_SNAP ? ' ณ ' + tFull(window.PHANGNGA_SNAP.at) : ''} · ` : '';
    const meta = { generated_at: raw.at, data_time, rain_day_end: day0(data_time || raw.at), version: 'phangnga-1.3', org_name: 'โครงการชลประทานพังงา', org_sub: 'สำนักงานชลประทานที่ 15 กรมชลประทาน\nแหล่งข้อมูล : ศูนย์อุทกวิทยาชลประทานภาคใต้ สำนักบริหารจัดการน้ำและอุทกวิทยา กรมชลประทาน',
      site_title: 'สถานการณ์น้ำจังหวัดพังงา โครงการชลประทานพังงา', notice: snapNote + noTele + 'ข้อมูลจากระบบโทรมาตรเป็นข้อมูลเบื้องต้นที่ยังไม่ผ่านการตรวจสอบ อาจคลาดเคลื่อนได้', stale_hours: 3, lost_hours: 24, series_days: 15,
      counts, off_counts, n_stations: ST.length, n_rain: ST.filter(s => s.rain).length, show_nodata: true, poll_sec: 120, alerts: [], center_note: null, interval_min: 15, live };
    // ฝนราย 15 นาที 24 ชม. ล่าสุด (96 ช่อง) ทุกสถานีให้สิ้นสุดเวลาเดียวกัน
    const rts = tl.filter(s => s.rain).map(s => s.rain_time);
    const end = rts.length ? Math.max(...rts) : (wm.rain15 && wm.rain15.end) || data_time;
    const n = 96, t0 = end - (n - 1) * STEP, r15 = [];
    out.filter(s => s.wm).forEach(s => { const x = wm.rain15 && wm.rain15.stations.find(y => y.code === s.code); if (!x || !s.rain) return;
      const v = Array(n).fill(null); x.v.forEach((val, i) => { const t = wm.rain15.end - (wm.rain15.n - 1 - i) * wm.rain15.step, j = Math.round((t - t0) / STEP); if (j >= 0 && j < n) v[j] = val; });
      r15.push({ code: s.code, name: s.name, subbasin: s.subbasin, basin: BASIN, v }); });
    tl.filter(s => s.rain).forEach(s => { const v = Array(n).fill(null); s._rain.forEach(([t, val]) => { const j = Math.round((t - t0) / STEP); if (j >= 0 && j < n) v[j] = val; });
      r15.push({ code: s.code, name: s.name, subbasin: s.subbasin, basin: BASIN, v }); });
    return { meta, stations: out, basins: [{ name: BASIN, subbasins: subs, counts: bc }], rain15: { generated_at: raw.at, end, step: STEP, n, stations: r15 }, by, cams };
  }
  async function series(code) {
    const s = DATA.by[code]; if (!s) throw new Error('no station');
    if (s.tele) return { code, name: s.name, t0: (s._wl[0] || s._rain[0] || [null])[0], step: STEP, wl: s.has_wl ? s._wl.map(([t, v]) => [t, v]) : [], q: [], rain: s.has_rain ? s._rain.map(([t, v]) => [t, v]) : [], qc: s._qc, wl_src: s.wl_src, rain_src: s.rain_src };
    if (WMSER[code]) return WMSER[code];
    const snap = window.PHANGNGA_SNAP && window.PHANGNGA_SNAP.series && window.PHANGNGA_SNAP.series[code];
    if (RAW.live && RAW.live.wm) { try { return (WMSER[code] = await fj(WMB + 'series/' + encodeURIComponent(code) + '.json')); } catch (e) { if (!snap) throw e; } }
    if (snap) return (WMSER[code] = snap);
    throw new Error('no series');
  }
  async function get(p) {
    p = p.split('?')[0];
    if (p === 'data/meta.json') { await refresh(); return DATA.meta; }
    if (!DATA) await refresh();
    if (p === 'data/stations.json') return { stations: DATA.stations };
    if (p === 'data/basins.json') return { basins: DATA.basins };
    if (p === 'data/rain15.json') return DATA.rain15;
    const m = p.match(/^data\/series\/(.+)\.json$/); if (m) return series(decodeURIComponent(m[1]));
    throw new Error('not found: ' + p);
  }

  // ------------------------------------------------------------ ขอบเขตอำเภอและจังหวัดบนแผนที่
  function overlay(map) {
    const G = window.PHANGNGA_GEO; if (!G || typeof L === 'undefined') return;
    if (!map.getPane('area')) { map.createPane('area'); map.getPane('area').style.zIndex = 340; }
    G.districts.forEach(d => L.polygon(d.g, { pane: 'area', color: '#5b6b78', weight: 1, dashArray: '4 4', fill: false, interactive: false }).addTo(map));
    L.polygon(G.province, { pane: 'area', color: '#0b62a4', weight: 2.2, fillColor: '#0b62a4', fillOpacity: 0.04, interactive: false }).addTo(map);
  }

  // ------------------------------------------------------------ กล้อง CCTV
  const camErr = "this.closest('.cam').classList.add('err')";
  const camCard = c => `<figure class="cam"><a href="${esc(c.url)}" target="_blank" rel="noopener" title="เปิดภาพขนาดเต็ม"><img src="${esc(c.url)}" alt="ภาพจากกล้อง CCTV ${esc(c.code)} ${esc(c.name)}" loading="lazy" referrerpolicy="no-referrer" onerror="${camErr}"><span class="camx">โหลดภาพไม่ได้ในขณะนี้</span></a>
    <figcaption><b>${esc(c.code)}</b> ${esc(c.name)}<div class="sub">อ.${esc(c.district || '')} · เวลาภาพในระบบ ${tShort(c.t)}</div>${c.at.length ? `<div class="sub">ดูข้อมูลน้ำ: ${c.at.map(x => `<a href="#/station/${encodeURIComponent(x)}">${esc(x)}</a>`).join(' · ')}</div>` : ''}</figcaption></figure>`;
  const camOff = c => `<li><b>${esc(c.code)}</b> ${esc(c.name)} · ${c.t ? 'ภาพล่าสุดในระบบ ' + tFull(c.t) : 'ยังไม่มีภาพในระบบ'}</li>`;
  function cctvPanel(s) {
    const cs = s.cams || []; if (!cs.length) return '';
    const on = cs.filter(c => c.live), off = cs.filter(c => !c.live);
    return `<div class="panel" style="margin-bottom:14px"><h3>ภาพจากกล้อง CCTV</h3>${on.length ? `<div class="cams one">${on.map(camCard).join('')}</div>` : ''}${off.length ? `<p class="muted small">ไม่มีภาพใหม่ใน 24 ชม. ล่าสุด จึงไม่แสดงภาพ</p><ul class="camoff">${off.map(camOff).join('')}</ul>` : ''}</div>`;
  }
  function cctvPage() {
    const cs = (DATA && DATA.cams) || [], on = cs.filter(c => c.live), off = cs.filter(c => !c.live);
    $('#view').innerHTML = pageHead('กล้อง CCTV', 'ภาพนิ่งล่าสุดจากกล้องที่สถานีโทรมาตร คลิกที่ภาพเพื่อดูขนาดเต็ม') +
      (on.length ? `<div class="cams">${on.map(camCard).join('')}</div>` : `<div class="empty">${cs.length ? 'ไม่มีกล้องที่มีภาพใหม่ใน 24 ชม. ล่าสุด' : 'ยังไม่มีข้อมูลกล้องจากระบบ telerid'}</div>`) +
      (off.length ? `<div class="panel" style="margin-top:14px"><h3>กล้องที่ไม่มีภาพใหม่ใน 24 ชม. ล่าสุด</h3><p class="muted small">ไม่แสดงภาพเก่า เพื่อไม่ให้เข้าใจผิดว่าเป็นสภาพปัจจุบัน ภาพจะกลับมาแสดงเองเมื่อมีภาพใหม่เข้ามา</p><ul class="camoff">${off.map(camOff).join('')}</ul></div>` : '') +
      `<p class="muted small">แหล่งภาพ: ระบบโทรมาตร กรมชลประทาน (telerid) · เวลาที่แน่นอนของภาพดูได้จากตัวเลขบนภาพ</p>`;
  }

  // ------------------------------------------------------------ หน้าคำอธิบาย (เขียนแยก 2 ภาษา)
  function about() {
    const en = LANG === 'en', tel = 'https://telerid.rid.go.th/', wmu = 'https://hydro8rid.github.io/Water-Monitoring/';
    const th = `<div class="panel about">
    <h2>เกี่ยวกับเว็บไซต์</h2><p>เว็บไซต์ของโครงการชลประทานพังงา สำนักงานชลประทานที่ 15 กรมชลประทาน แหล่งข้อมูล : ศูนย์อุทกวิทยาชลประทานภาคใต้ สำนักบริหารจัดการน้ำและอุทกวิทยา กรมชลประทาน แสดงระดับน้ำ ปริมาณน้ำ และฝนจากสถานีโทรมาตรที่ตั้งอยู่ในจังหวัดพังงา</p>
    <h2>แหล่งข้อมูล</h2><p>• สถานีรหัส X: ระดับน้ำ ปริมาณน้ำ ฝน ย้อนหลัง 15 วัน จากชุดข้อมูลของ <a href="${wmu}" target="_blank" rel="noopener">Water-Monitoring</a> ศูนย์อุทกวิทยาชลประทานภาคใต้ เลือกทุกสถานีที่ระบุจังหวัดพังงา<br>
    • สถานีโทรมาตรอื่น: ระดับน้ำและฝนราย 15 นาทีย้อนหลังประมาณ 7 วัน จาก <a href="${tel}" target="_blank" rel="noopener">ระบบโทรมาตร กรมชลประทาน (telerid.rid.go.th)</a> เลือกทุกสถานีที่ระบบระบุจังหวัดพังงา ดึงจากเบราว์เซอร์โดยตรงทุกประมาณ 10 นาที ถ้ารหัสสถานีซ้ำกันใช้ชุด Water-Monitoring<br>
    • ภาพกล้อง CCTV: ภาพนิ่งจากระบบ telerid แสดงในสถานีที่ตรงกันและสถานีที่อยู่จุดเดียวกัน (ห่างกันไม่เกิน 300 ม.) เฉพาะภาพที่เวลาในระบบไม่เกิน 24 ชม.<br>
    • เว็บนี้ไม่ได้รวมสถานีของหน่วยงานอื่นที่ไม่อยู่ในสองระบบข้างต้น<br>
    • ขอบเขตจังหวัดและอำเภอจาก <a href="https://github.com/chingchai/OpenGISData-Thailand" target="_blank" rel="noopener">OpenGISData-Thailand</a> (CC BY 4.0) ลดรายละเอียดเส้นเพื่อแสดงผล · ภาพเรดาร์ฝนจาก <a href="https://www.rainviewer.com/" target="_blank" rel="noopener">RainViewer</a></p>
    <h2>สถานะระดับน้ำ</h2><p><span class="badge normal"><i>✓</i>ปกติ</span> ต่ำกว่าเกณฑ์เฝ้าระวัง · <span class="badge watch"><i>●</i>เฝ้าระวัง</span> ถึงเกณฑ์สีเหลือง · <span class="badge flood"><i>▲</i>ล้นตลิ่ง</span> ถึงเกณฑ์สีแดง<br>
    สถานี X: เกณฑ์สีเหลือง = ระดับเฝ้าระวัง, เกณฑ์สีแดง = ระดับตลิ่ง ตามชุดข้อมูล Water-Monitoring · สถานีโทรมาตรอื่น: เกณฑ์สีเหลือง = ค่าเกณฑ์เตือนภัย (warning) และเกณฑ์สีแดง = ค่าเกณฑ์วิกฤต (critical) ที่ตั้งไว้ในระบบ telerid ซึ่งไม่จำเป็นต้องเท่ากับระดับตลิ่ง จึงไม่แสดงค่า "เทียบตลิ่ง" ให้สถานีกลุ่มนี้</p>
    <h2>แนวโน้ม</h2><p>สถานีจาก telerid: เปรียบเทียบระดับน้ำล่าสุดกับ 1 ชม. ก่อนหน้า เปลี่ยนไม่เกิน ±2 ซม. = ทรงตัว (ตั้งค่าให้ใกล้เคียงกับที่พบในข้อมูลของ Water-Monitoring) · ข้อมูลเก่ากว่า 3 ชม. = ไม่เป็นปัจจุบัน · สถานีหรือตัววัด (ระดับน้ำ/ฝน) ที่ไม่มีข้อมูลเข้ามาใน 24 ชม. ล่าสุด จะแสดงสถานะขาดการติดต่อ ยกเว้นสถานีที่ซ้ำจุดกัน (ห่างกันไม่เกิน 300 ม.) จะซ่อนตัวที่ไม่มีข้อมูล และกลับมาแสดงเองเมื่อมีข้อมูล</p>
    <h2>การกรองค่าผิดปกติ</h2><p>ค่าจากโทรมาตร telerid ผ่านการกรองอัตโนมัติก่อนแสดง: ระดับน้ำที่เปลี่ยนเกิน 0.5 ม. ภายใน 15 นาทีเทียบกับค่าก่อนหน้า (เช่น กระโดดขึ้นแล้วกลับทันที) จะไม่แสดง ถ้าระดับใหม่คงที่ต่อเนื่อง 1 ชม. ถือเป็นค่าจริง · ฝนเกิน 60 มม. ใน 15 นาทีจะไม่แสดง · หน้าสถานีจะบอกจำนวนค่าที่ถูกกรอง · สถานี X ใช้ค่าที่ผ่านการตรวจของ Water-Monitoring</p>
    <h2>ฝน</h2><p>ฝนรายวันนับตามวันปฏิทิน 00:00–24:00 น. (ระบบ telerid เองสรุปฝนรายวันช่วง 07:00–07:00 น. ตัวเลขจึงอาจต่างจากหน้า telerid) · สีปริมาณฝน 24 ชม. ตามเกณฑ์กรมอุตุนิยมวิทยา: <span class="rc c1">0.1–10.0</span> เล็กน้อย <span class="rc c2">10.1–35.0</span> ปานกลาง <span class="rc c3">35.1–90.0</span> หนัก <span class="rc c4">≥ 90.1</span> หนักมาก · สีความเข้มฝนใช้ชุดสี Universal Blue ของ RainViewer ชุดเดียวกับภาพเรดาร์</p>
    <h2>เวลา</h2><p>เวลาทั้งหมดเป็นเวลาประเทศไทย ข้อมูลล่าสุด ${tFull(META.data_time)} · ปรับปรุงชุดข้อมูล ${tFull(META.generated_at)}</p></div>`;
    const enH = `<div class="panel about">
    <h2>About this website</h2><p>Website of the Phang Nga Irrigation Project, Regional Irrigation Office 15, Royal Irrigation Department. Data source: Southern Region Irrigation Hydrology Center, Bureau of Water Management and Hydrology, Royal Irrigation Department. It shows water level, discharge and rainfall from telemetry stations located in Phang Nga Province.</p>
    <h2>Data sources</h2><p>• X stations: water level, discharge and rainfall for the last 15 days from the <a href="${wmu}" target="_blank" rel="noopener">Water-Monitoring</a> dataset of the Southern Region Irrigation Hydrology Center, taking every station listed in Phang Nga Province.<br>
    • Other telemetry stations: 15-minute water level and rainfall for about the last 7 days from the <a href="${tel}" target="_blank" rel="noopener">RID telemetry system (telerid.rid.go.th)</a>, taking every station the system lists in Phang Nga Province, read directly by the browser about every 10 minutes. Where a station code appears in both, the Water-Monitoring data are used.<br>
    • CCTV: still images from telerid, shown at the matching station and at stations in the same place (within 300 m), only when the image time in the system is within 24 h.<br>
    • Stations of other agencies that are in neither system are not included.<br>
    • Province and district boundaries from <a href="https://github.com/chingchai/OpenGISData-Thailand" target="_blank" rel="noopener">OpenGISData-Thailand</a> (CC BY 4.0), simplified for display · Rain radar imagery from <a href="https://www.rainviewer.com/" target="_blank" rel="noopener">RainViewer</a>.</p>
    <h2>Water level status</h2><p><span class="badge normal"><i>✓</i>Normal</span> below the watch level · <span class="badge watch"><i>●</i>Watch</span> at or above the yellow threshold · <span class="badge flood"><i>▲</i>Overflow</span> at or above the red threshold<br>
    X stations: yellow = watch level, red = bank level, from the Water-Monitoring dataset · Other telemetry stations: yellow = the warning value and red = the critical value set in the telerid system. These are not necessarily the bank level, so no "vs. bank" value is shown for these stations.</p>
    <h2>Trend</h2><p>Telerid stations: latest water level compared with 1 hour earlier; a change within ±2 cm is shown as steady (set close to what is observed in the Water-Monitoring data) · Data older than 3 h = not current · Stations or sensors (water level/rain) with no data in the last 24 hours are marked as lost contact, except at overlapping stations (within 300 m of each other), where the one without data is hidden until data arrive again.</p>
    <h2>Outlier filtering</h2><p>Telerid values are filtered automatically before display: a water level change of more than 0.5 m within 15 minutes from the previous value (e.g. a spike that jumps and returns) is hidden; if the new level stays steady for 1 hour it is accepted as real · Rainfall over 60 mm in 15 minutes is hidden · The station page shows how many values were filtered · X stations use the quality-checked values of Water-Monitoring.</p>
    <h2>Rainfall</h2><p>Daily rainfall uses calendar days 00:00–24:00 (the telerid site itself sums daily rain 07:00–07:00, so figures may differ from telerid) · 24-hour rainfall colours follow the Thai Meteorological Department classes: <span class="rc c1">0.1–10.0</span> light <span class="rc c2">10.1–35.0</span> moderate <span class="rc c3">35.1–90.0</span> heavy <span class="rc c4">≥ 90.1</span> very heavy · Rain intensity colours use RainViewer's Universal Blue scheme, the same as the radar layer.</p>
    <h2>Time</h2><p>All times are Thailand time (UTC+7). Latest data ${tFull(META.data_time)} · Dataset updated ${tFull(META.generated_at)}</p></div>`;
    $('#view').innerHTML = pageHead(en ? 'About this website' : 'คำอธิบาย', en ? 'Data sources, thresholds and how to read the pages' : 'แหล่งข้อมูล เกณฑ์ และวิธีอ่านข้อมูล') + (en ? enH : th);
  }

  // ------------------------------------------------------------ ระบบ 2 ภาษา (แปลข้อความไทยบนหน้าจอเป็นอังกฤษด้วยพจนานุกรม)
  let RE = null, DICT = null;
  function prep() {
    DICT = window.PHANGNGA_DICT || {};
    const keys = Object.keys(DICT).sort((a, b) => b.length - a.length).map(k => k.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'));
    RE = keys.length ? new RegExp(keys.join('|'), 'g') : null;
  }
  const tr = s => (RE && /[\u0E00-\u0E7F]/.test(s)) ? s.replace(RE, m => DICT[m]) : s;
  const ATTR = ['title', 'aria-label', 'placeholder', 'alt'];
  function walk(root) {
    if (!RE) return;
    if (root.nodeType === 3) { const v = tr(root.nodeValue); if (v !== root.nodeValue) root.nodeValue = v; return; }
    if (root.nodeType !== 1) return;
    if (root.closest && root.closest('[data-notr]')) return;
    const fix = el => ATTR.forEach(a => { const v = el.getAttribute && el.getAttribute(a); if (v && /[\u0E00-\u0E7F]/.test(v)) el.setAttribute(a, tr(v)); });
    fix(root); root.querySelectorAll('*').forEach(fix);
    const w = document.createTreeWalker(root, NodeFilter.SHOW_TEXT); let n;
    while ((n = w.nextNode())) { if (n.parentNode && n.parentNode.closest && n.parentNode.closest('[data-notr]')) continue; const v = tr(n.nodeValue); if (v !== n.nodeValue) n.nodeValue = v; }
  }
  function i18nStart() {
    document.documentElement.lang = LANG;
    const b = document.getElementById('langBtn');
    if (b) { b.textContent = LANG === 'en' ? 'ไทย' : 'EN'; b.title = LANG === 'en' ? 'เปลี่ยนเป็นภาษาไทย' : 'Switch to English'; b.onclick = () => { try { localStorage.setItem('phangnga-lang', LANG === 'en' ? 'th' : 'en'); } catch { } location.reload(); }; }
    if (LANG !== 'en') return;
    prep(); walk(document.body);
    const OPT = { childList: true, subtree: true, characterData: true, attributes: true, attributeFilter: ATTR };
    const mo = new MutationObserver(ms => { mo.disconnect();
      for (const m of ms) { if (m.type === 'childList') m.addedNodes.forEach(walk); else walk(m.target); }
      mo.takeRecords(); mo.observe(document.body, OPT); });
    mo.observe(document.body, OPT);
    const t = new MutationObserver(() => { const v = tr(document.title); if (v !== document.title) document.title = v; });
    t.observe(document.querySelector('title'), { childList: true, characterData: true, subtree: true }); document.title = tr(document.title);
  }
  const district = d => LANG === 'en' ? (AMP_EN[d] || d) : d;
  return { get, overlay, cctvPanel, cctvPage, about, i18nStart, tr, district, get data() { return DATA; }, get raw() { return RAW; } };
})();
