// Geo Race scoreboard API: one Upstash Redis hash holding each player's public scores.
const crypto = require('crypto');
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const KEY = 'georace:players';
const UKEY = 'georace:users';
const MAX_RUNS = 300;
const DKEY = /^\d{4}-\d{2}-\d{2}(-flags)?$/;

async function redis(cmd) {
  const r = await fetch(RURL, {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + RTOK, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmd),
  });
  const j = await r.json();
  if (j.error) throw new Error(j.error);
  return j.result;
}

const int = (v, max) => (Number.isFinite(+v) ? Math.max(0, Math.min(max, Math.round(+v))) : 0);
const sint = (v, max) => (Number.isFinite(+v) ? Math.max(-max, Math.min(max, Math.round(+v))) : 0);
const str = (v, max) => (typeof v === 'string' ? v.trim().slice(0, max) : '');

function cleanBest(b) {
  const out = {};
  if (!b || typeof b !== 'object') return out;
  for (const k of Object.keys(b).slice(0, 60)) {
    if (!/^(map|flags)-(std|all)-\d{2,3}$/.test(k)) continue;
    const v = b[k] || {};
    out[k] = { score: sint(v.score, 100000), correct: int(v.correct, 1000), avg: int(v.avg, 600000), t: int(v.t, 9e15) };
  }
  return out;
}

function cleanDaily(d, prev) {
  const out = {};
  const keys = new Set([...Object.keys(prev || {}), ...Object.keys(d || {})]);
  for (const k of [...keys].filter((k) => /^\d{4}-\d{2}-\d{2}(-flags)?$/.test(k)).sort().slice(-28)) {
    const p = prev && prev[k];
    if (p && typeof p.score === 'number') { out[k] = p; continue; } // a finished daily can't be replayed or changed
    const v = (d && d[k]) || p;
    if (!v || typeof v !== 'object') continue;
    const e = { name: str(v.name, 28), t: int(v.t, 9e15) };
    if (typeof v.score === 'number') {
      Object.assign(e, { score: sint(v.score, 100000), correct: int(v.correct, 1000), wrong: int(v.wrong, 5000), avg: int(v.avg, 600000), grid: str(v.grid, 600) });
    } else e.started = int(v.started, 9e15) || Date.now();
    out[k] = e;
  }
  return out;
}

// Usernames that belong to the same person: every alias is stored and shown under the main name.
const ALIAS = { gebs: 'gabby' };
const DISPLAY = { gabby: 'Gabby' };
function rawSlug(n) {
  return String(n || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40);
}
function userSlug(n) { const s = rawSlug(n); return ALIAS[s] || s; }
const aliasesOf = (k) => Object.keys(ALIAS).filter((a) => ALIAS[a] === k);
const showName = (k, n) => DISPLAY[k] || n;
async function getUser(k) {
  let user = null;
  try { const raw = await redis(['HGET', UKEY, k]); user = raw ? JSON.parse(raw) : null; } catch (e) {}
  for (const a of aliasesOf(k)) {
    let other = null;
    try { const raw = await redis(['HGET', UKEY, a]); other = raw ? JSON.parse(raw) : null; } catch (e) {}
    if (!other) continue;
    user = user && Array.isArray(user.runs) ? user : { name: other.name, created: other.created || Date.now(), runs: [] };
    const seen = new Set(user.runs.map((r) => r.t + ':' + r.score));
    for (const r of other.runs || []) if (!seen.has(r.t + ':' + r.score)) user.runs.push(r);
    user.runs.sort((x, y) => x.t - y.t); user.runs = user.runs.slice(-MAX_RUNS);
    user.created = Math.min(user.created || Date.now(), other.created || Date.now());
    user.updated = Date.now();
    await redis(['HSET', UKEY, k, JSON.stringify(user)]);
    await redis(['HDEL', UKEY, a]);
  }
  if (user) user.name = showName(k, user.name);
  return user;
}
async function getDaily(hk, k) {
  let found = null;
  for (const id of [k, ...aliasesOf(k)]) {
    try { const raw = await redis(['HGET', hk, id]); const v = raw ? JSON.parse(raw) : null;
      if (v && (!found || (typeof v.score === 'number' && typeof found.score !== 'number') || (typeof v.score === 'number' && v.score > found.score))) found = v; } catch (e) {}
  }
  return found;
}
const CONTS = ['Africa', 'Asia', 'Europe', 'North America', 'South America', 'Oceania'];
function cleanRun(r) {
  if (!r || typeof r !== 'object') return null;
  const kind = ['daily', 'practice', 'challenge'].includes(r.kind) ? r.kind : 'practice';
  const cont = {};
  for (const c of CONTS) { const v = (r.cont && r.cont[c]) || [0, 0]; cont[c] = [int(v[0], 1000), int(v[1], 1000)]; }
  const run = { t: int(r.t, 9e15) || Date.now(), kind, mode: r.mode === 'flags' ? 'flags' : 'map', time: int(r.time, 600),
    score: sint(r.score, 100000), correct: int(r.correct, 1000), wrong: int(r.wrong, 5000), passes: int(r.passes, 1000),
    avg: int(r.avg, 600000), fast: int(r.fast, 600000), streak: int(r.streak, 1000), cont };
  if (kind === 'daily' && /^\d{4}-\d{2}-\d{2}(-flags)?$/.test(String(r.d || ''))) run.d = r.d;
  return run;
}


/* ---------- live online duels (two devices) ---------- */
const RKEY = (c) => 'georace:room:' + c;
const ROOM_TTL = 60 * 60 * 3;
const PEN_W = 20, PEN_S = 50, TIME_PEN = 5000;
const tok = () => crypto.randomBytes(12).toString('hex');
const newCode = () => { const A = 'ABCDEFGHJKMNPQRSTUVWXYZ'; let c = ''; for (let i = 0; i < 4; i++) c += A[crypto.randomInt(A.length)]; return c; };
async function loadRoom(code) { const raw = await redis(['GET', RKEY(code)]); try { return raw ? JSON.parse(raw) : null; } catch (e) { return null; } }
async function saveRoom(st) { await redis(['SET', RKEY(st.code), JSON.stringify(st), 'EX', ROOM_TTL]); }
function settle(st, now) {
  // the game starts at startAt; the active player's clock runs from turnStart
  if (st.status === 'countdown' && now >= st.startAt) st.status = 'playing';
  if (st.status === 'playing') {
    const p = st.players[st.active], left = p.clock - (now - st.turnStart);
    if (left <= 0) { p.clock = 0; st.turnStart = now; st.status = 'over'; st.v++; return true; }
  }
  return false;
}
function publicRoom(st, now) {
  return { code: st.code, v: st.v, status: st.status, mode: st.mode, time: st.time, pool: st.pool, win: st.win, deck: st.deck,
    players: st.players.map((p) => ({ name: p.name, clock: p.clock, score: p.score, log: p.log })),
    active: st.active, idx: st.idx, wrongs: st.wrongs, turnStart: st.turnStart, curStart: st.curStart, startAt: st.startAt, ev: st.ev, now };
}
async function roomAction(b, now) {
  const code = String(b.code || '').toUpperCase().replace(/[^A-Z]/g, '').slice(0, 4);
  if (b.action === 'room-create') {
    const deck = Array.isArray(b.deck) ? b.deck.filter((x) => /^[A-Z]{3}$/.test(x)).slice(0, 260) : [];
    if (deck.length < 20) return { status: 400, body: { ok: false, error: 'Bad deck' } };
    let c = newCode(); for (let i = 0; i < 5 && (await redis(['EXISTS', RKEY(c)])); i++) c = newCode();
    const time = [45, 60, 90, 120, 180, 300].includes(+b.time) ? +b.time : 60;
    const st = { code: c, v: 1, status: 'lobby', mode: b.mode === 'flags' ? 'flags' : 'map', time, pool: b.pool === 'all' ? 'all' : 'std', win: b.win === 'points' ? 'points' : 'clock', deck,
      players: [{ name: str(b.name, 28) || 'Player 1', token: tok(), clock: time * 1000, score: 0, log: [] }], active: 0, idx: 0, wrongs: [], turnStart: 0, curStart: 0, startAt: 0, ev: null, created: now };
    await saveRoom(st);
    return { status: 200, body: { ok: true, seat: 0, token: st.players[0].token, room: publicRoom(st, now) } };
  }
  const st = await loadRoom(code);
  if (!st) return { status: 404, body: { ok: false, error: 'Game not found. Check the code.' } };
  if (b.action === 'room-join') {
    if (st.players.length >= 2) return { status: 409, body: { ok: false, error: 'That game already has two players.' } };
    let name = str(b.name, 28) || 'Player 2';
    if (name.toLowerCase() === st.players[0].name.toLowerCase()) name += ' 2';
    st.players.push({ name, token: tok(), clock: st.time * 1000, score: 0, log: [] }); st.v++;
    await saveRoom(st);
    return { status: 200, body: { ok: true, seat: 1, token: st.players[1].token, room: publicRoom(st, now) } };
  }
  const seat = st.players.findIndex((p) => p.token === String(b.token || ''));
  if (seat < 0) return { status: 403, body: { ok: false, error: 'Not a player in this game.' } };
  if (b.action === 'room-start') {
    if (seat !== 0) return { status: 403, body: { ok: false, error: 'Only the host can start.' } };
    if (st.players.length < 2) return { status: 409, body: { ok: false, error: 'Waiting for a second player.' } };
    if (st.status !== 'lobby') return { status: 200, body: { ok: true, room: publicRoom(st, now) } };
    st.status = 'countdown'; st.startAt = now + 4500; st.turnStart = st.startAt; st.curStart = st.startAt; st.active = crypto.randomInt(2); st.idx = 0; st.wrongs = []; st.v++;
    await saveRoom(st);
    return { status: 200, body: { ok: true, room: publicRoom(st, now) } };
  }
  if (b.action === 'room-leave') {
    if (st.status === 'lobby') { st.status = 'closed'; st.v++; await saveRoom(st); }
    else if (st.status === 'playing' || st.status === 'countdown') { st.players[seat].clock = 0; st.active = seat; st.status = 'over'; st.ev = { seq: st.v + 1, seat, kind: 'leave' }; st.v++; await saveRoom(st); }
    return { status: 200, body: { ok: true, room: publicRoom(st, now) } };
  }
  if (b.action === 'room-act') {
    settle(st, now);
    if (st.status !== 'playing' || seat !== st.active || +b.idx !== st.idx) { await saveRoom(st); return { status: 200, body: { ok: true, stale: true, room: publicRoom(st, now) } }; }
    const p = st.players[seat], kind = b.kind, a3 = st.deck[st.idx % st.deck.length];
    p.clock -= now - st.turnStart; st.turnStart = now;
    if (kind === 'correct') {
      p.score += 100; p.log.push({ a3, res: 'ok', t: now - st.curStart, wrong: st.wrongs.length });
      st.idx++; st.wrongs = []; st.active = 1 - seat; st.curStart = now;
    } else if (kind === 'wrong') {
      p.clock -= TIME_PEN; p.score -= PEN_W; st.wrongs.push(str(b.guess, 40));
    } else if (kind === 'skip') {
      p.clock -= TIME_PEN; p.score -= PEN_S; p.log.push({ a3, res: 'pass', t: now - st.curStart, wrong: st.wrongs.length });
      st.idx++; st.wrongs = []; st.curStart = now;
    } else return { status: 400, body: { ok: false, error: 'Bad move' } };
    st.ev = { seq: st.v + 1, seat, kind, guess: kind === 'wrong' ? str(b.guess, 40) : '', a3 };
    if (p.clock <= 0) { p.clock = 0; st.active = seat; st.status = 'over'; }
    st.v++; await saveRoom(st);
    return { status: 200, body: { ok: true, room: publicRoom(st, now) } };
  }
  return { status: 400, body: { ok: false, error: 'Unknown action' } };
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) return res.status(503).json({ ok: false, error: 'Database not connected' });
  try {
    if (req.method === 'GET' && req.query && req.query.room) {
      const now = Date.now(), st = await loadRoom(String(req.query.room).toUpperCase().replace(/[^A-Z]/g, '').slice(0, 4));
      if (!st) return res.status(404).json({ ok: false, error: 'Game not found. Check the code.' });
      if (settle(st, now)) await saveRoom(st);
      return res.status(200).json({ ok: true, room: publicRoom(st, now) });
    }
    if (req.method === 'GET' && req.query && req.query.daily) {
      const dk = String(req.query.daily);
      if (!DKEY.test(dk)) return res.status(400).json({ ok: false, error: 'Bad day' });
      const flat = (await redis(['HGETALL', 'georace:daily:' + dk])) || [];
      const entries = [];
      const byId = new Map();
      const keep = (id, e) => { const p = byId.get(id); if (!p || (typeof e.score === 'number' && (typeof p.score !== 'number' || e.score > p.score))) byId.set(id, e); };
      for (let i = 0; i < flat.length; i += 2) { try { const id = ALIAS[flat[i]] || flat[i]; const e = JSON.parse(flat[i + 1]); keep(id, Object.assign({}, e, { id, name: showName(id, e.name) })); } catch (e) {} }
      for (const e of byId.values()) entries.push(e);
      // Include scores saved the older way (per browser) before names were tracked, once per name.
      const seen = new Set(entries.map((e) => e.id));
      const pflat = (await redis(['HGETALL', KEY])) || [];
      for (let i = 0; i < pflat.length; i += 2) {
        try {
          const v = JSON.parse(pflat[i + 1]); const e = v.daily && v.daily[dk];
          const id = e && userSlug(e.name || v.name);
          if (e && typeof e.score === 'number' && id && !seen.has(id)) { seen.add(id); entries.push(Object.assign({ id }, e, { name: showName(id, e.name || v.name) })); }
        } catch (e) {}
      }
      return res.status(200).json({ ok: true, entries });
    }
    if (req.method === 'GET' && req.query && req.query.user) {
      const k = userSlug(req.query.user);
      if (!k) return res.status(400).json({ ok: false, error: 'Bad username' });
      const user = await getUser(k);
      return res.status(200).json({ ok: true, user });
    }
    if (req.method === 'GET') {
      const flat = (await redis(['HGETALL', KEY])) || [];
      const players = [];
      for (let i = 0; i < flat.length; i += 2) {
        try { const v = JSON.parse(flat[i + 1]); if (v && v.name) v.name = showName(userSlug(v.name), v.name); players.push({ id: flat[i], v }); } catch (e) {}
      }
      return res.status(200).json({ ok: true, players });
    }
    if (req.method === 'POST') {
      let b = req.body;
      if (typeof b === 'string') b = JSON.parse(b || '{}');
      if (b && typeof b.action === 'string' && b.action.startsWith('room-')) {
        const r = await roomAction(b, Date.now());
        return res.status(r.status).json(r.body);
      }
      if (b && (b.action === 'dstart' || b.action === 'dfinish')) {
        const dk = String(b.key || ''), name = str(b.name, 28), k = userSlug(name);
        if (!DKEY.test(dk) || !k) return res.status(400).json({ ok: false, error: 'Bad request' });
        const hk = 'georace:daily:' + dk;
        if (b.action === 'dstart') {
          for (const a of aliasesOf(k)) {
            let v = null; try { const raw = await redis(['HGET', hk, a]); v = raw ? JSON.parse(raw) : null; } catch (e) {}
            if (v) return res.status(200).json({ ok: true, played: v });
          }
          const added = await redis(['HSETNX', hk, k, JSON.stringify({ name, started: Date.now() })]);
          await redis(['EXPIRE', hk, 60 * 60 * 24 * 45]);
          if (added === 1) {
            // A score saved the older way today under this name still counts as today's try.
            const pflat = (await redis(['HGETALL', KEY])) || [];
            for (let i = 0; i < pflat.length; i += 2) {
              try { const v = JSON.parse(pflat[i + 1]); const e = v.daily && v.daily[dk];
                if (e && typeof e.score === 'number' && userSlug(e.name || v.name) === k) { await redis(['HSET', hk, k, JSON.stringify(Object.assign({}, e, { name }))]); return res.status(200).json({ ok: true, played: e }); } } catch (e) {}
            }
            return res.status(200).json({ ok: true, started: true });
          }
          const prev = await getDaily(hk, k);
          return res.status(200).json({ ok: true, played: prev || { name } });
        }
        const prev = await getDaily(hk, k);
        if (prev && typeof prev.score === 'number') return res.status(200).json({ ok: true, kept: true });
        const v = b.entry || {};
        const e = { name, t: Date.now(), score: sint(v.score, 100000), correct: int(v.correct, 1000), wrong: int(v.wrong, 5000), avg: int(v.avg, 600000), grid: str(v.grid, 600) };
        await redis(['HSET', hk, k, JSON.stringify(e)]);
        await redis(['EXPIRE', hk, 60 * 60 * 24 * 45]);
        return res.status(200).json({ ok: true, saved: true });
      }
      if (b && (b.action === 'run' || b.action === 'import')) {
        const name = str(b.name, 28), k = userSlug(name);
        if (!k) return res.status(400).json({ ok: false, error: 'Bad username' });
        let user = await getUser(k);
        if (b.action === 'import' && user && user.runs && user.runs.length) return res.status(200).json({ ok: true, skipped: true });
        user = user && Array.isArray(user.runs) ? user : { name, created: Date.now(), runs: [] };
        user.name = showName(k, name);
        const add = (b.action === 'run' ? [b.run] : Array.isArray(b.runs) ? b.runs.slice(0, MAX_RUNS) : []).map(cleanRun).filter(Boolean);
        user.runs = user.runs.concat(add).sort((x, y) => x.t - y.t).slice(-MAX_RUNS);
        user.updated = Date.now();
        await redis(['HSET', UKEY, k, JSON.stringify(user)]);
        return res.status(200).json({ ok: true, user });
      }
      const secret = String((b && b.secret) || '');
      if (!/^[a-f0-9]{32,64}$/.test(secret)) return res.status(400).json({ ok: false, error: 'Bad player key' });
      const id = crypto.createHash('sha256').update(secret).digest('hex').slice(0, 20);
      const prevRaw = await redis(['HGET', KEY, id]);
      let prev = {};
      try { prev = prevRaw ? JSON.parse(prevRaw) : {}; } catch (e) {}
      const d = (b && b.doc) || {};
      const doc = {
        name: str(d.name, 28) || prev.name || 'Player',
        best: cleanBest(d.best || prev.best),
        daily: cleanDaily(d.daily, prev.daily),
        updated: Date.now(),
      };
      await redis(['HSET', KEY, id, JSON.stringify(doc)]);
      return res.status(200).json({ ok: true, id });
    }
    res.setHeader('Allow', 'GET, POST');
    return res.status(405).json({ ok: false, error: 'Method not allowed' });
  } catch (e) {
    return res.status(500).json({ ok: false, error: String((e && e.message) || e) });
  }
};
