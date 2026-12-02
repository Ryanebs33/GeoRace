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

function userSlug(n) {
  return String(n || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40);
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

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!RURL || !RTOK) return res.status(503).json({ ok: false, error: 'Database not connected' });
  try {
    if (req.method === 'GET' && req.query && req.query.daily) {
      const dk = String(req.query.daily);
      if (!DKEY.test(dk)) return res.status(400).json({ ok: false, error: 'Bad day' });
      const flat = (await redis(['HGETALL', 'georace:daily:' + dk])) || [];
      const entries = [];
      for (let i = 0; i < flat.length; i += 2) { try { entries.push(Object.assign({ id: flat[i] }, JSON.parse(flat[i + 1]))); } catch (e) {} }
      // Include scores saved the older way (per browser) before names were tracked, once per name.
      const seen = new Set(entries.map((e) => e.id));
      const pflat = (await redis(['HGETALL', KEY])) || [];
      for (let i = 0; i < pflat.length; i += 2) {
        try {
          const v = JSON.parse(pflat[i + 1]); const e = v.daily && v.daily[dk];
          const id = e && userSlug(e.name || v.name);
          if (e && typeof e.score === 'number' && id && !seen.has(id)) { seen.add(id); entries.push(Object.assign({ id }, e, { name: e.name || v.name })); }
        } catch (e) {}
      }
      return res.status(200).json({ ok: true, entries });
    }
    if (req.method === 'GET' && req.query && req.query.user) {
      const k = userSlug(req.query.user);
      if (!k) return res.status(400).json({ ok: false, error: 'Bad username' });
      const raw = await redis(['HGET', UKEY, k]);
      let user = null;
      try { user = raw ? JSON.parse(raw) : null; } catch (e) {}
      return res.status(200).json({ ok: true, user });
    }
    if (req.method === 'GET') {
      const flat = (await redis(['HGETALL', KEY])) || [];
      const players = [];
      for (let i = 0; i < flat.length; i += 2) {
        try { players.push({ id: flat[i], v: JSON.parse(flat[i + 1]) }); } catch (e) {}
      }
      return res.status(200).json({ ok: true, players });
    }
    if (req.method === 'POST') {
      let b = req.body;
      if (typeof b === 'string') b = JSON.parse(b || '{}');
      if (b && (b.action === 'dstart' || b.action === 'dfinish')) {
        const dk = String(b.key || ''), name = str(b.name, 28), k = userSlug(name);
        if (!DKEY.test(dk) || !k) return res.status(400).json({ ok: false, error: 'Bad request' });
        const hk = 'georace:daily:' + dk;
        if (b.action === 'dstart') {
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
          let prev = null; try { prev = JSON.parse(await redis(['HGET', hk, k])); } catch (e) {}
          return res.status(200).json({ ok: true, played: prev || { name } });
        }
        let prev = null; try { prev = JSON.parse(await redis(['HGET', hk, k])); } catch (e) {}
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
        const raw = await redis(['HGET', UKEY, k]);
        let user = null;
        try { user = raw ? JSON.parse(raw) : null; } catch (e) {}
        if (b.action === 'import' && user && user.runs && user.runs.length) return res.status(200).json({ ok: true, skipped: true });
        user = user && Array.isArray(user.runs) ? user : { name, created: Date.now(), runs: [] };
        user.name = name;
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
