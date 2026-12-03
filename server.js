const express = require('express');
const http = require('http');
const crypto = require('crypto');
const path = require('path');
const { Server } = require('socket.io');
const { DatabaseSync } = require('node:sqlite'); // Node 22.5+, no native build needed

const PORT = process.env.PORT || 3000;
const ADMIN_KEY = process.env.ADMIN_SETUP_KEY || ''; // owner-only secret: whoever knows it can claim admin. No key = nobody is admin.
const DB_FILE = process.env.DB_PATH || path.join(__dirname, 'data.db');
const REMOTE_URL = (process.env.TURSO_URL || '').trim().replace(/^(libsql|turso|wss?):\/\//, 'https://').replace(/\/+$/, '');
const REMOTE_TOKEN = (process.env.TURSO_TOKEN || '').trim();
const REMOTE = !!(REMOTE_URL && REMOTE_TOKEN);
const fs = require('fs');
if (REMOTE) for (const f of [DB_FILE, DB_FILE + '-wal', DB_FILE + '-shm']) { try { fs.unlinkSync(f); } catch (e) {} } // rebuilt from Turso at boot
const db = new DatabaseSync(DB_FILE);
try { db.exec('PRAGMA journal_mode = WAL'); } catch (e) {}
const SCHEMA = [
`CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, username TEXT UNIQUE, name TEXT, pass TEXT, salt TEXT, bio TEXT DEFAULT '', created INTEGER, avatar TEXT, verified INTEGER DEFAULT 0, last_seen INTEGER DEFAULT 0, email TEXT, is_admin INTEGER DEFAULT 0, banned INTEGER DEFAULT 0, ban_reason TEXT DEFAULT '', email_verified INTEGER DEFAULT 0, verify_req INTEGER DEFAULT 0)`,
`CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user_id INTEGER)`,
`CREATE TABLE IF NOT EXISTS friends(a INTEGER, b INTEGER, status TEXT, PRIMARY KEY(a,b))`,
`CREATE TABLE IF NOT EXISTS posts(id INTEGER PRIMARY KEY, user_id INTEGER, text TEXT, created INTEGER, image TEXT, images TEXT, video TEXT, edited INTEGER DEFAULT 0, page_id INTEGER, share TEXT)`,
`CREATE TABLE IF NOT EXISTS likes(post_id INTEGER, user_id INTEGER, PRIMARY KEY(post_id,user_id))`,
`CREATE TABLE IF NOT EXISTS comments(id INTEGER PRIMARY KEY, post_id INTEGER, user_id INTEGER, text TEXT, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS dms(id INTEGER PRIMARY KEY, from_id INTEGER, to_id INTEGER, text TEXT, created INTEGER, image TEXT, read INTEGER DEFAULT 0, audio TEXT)`,
`CREATE TABLE IF NOT EXISTS groups_(id INTEGER PRIMARY KEY, name TEXT, owner INTEGER, description TEXT DEFAULT '', public INTEGER DEFAULT 0, avatar TEXT)`,
`CREATE TABLE IF NOT EXISTS group_members(group_id INTEGER, user_id INTEGER, last_read INTEGER DEFAULT 0, PRIMARY KEY(group_id,user_id))`,
`CREATE TABLE IF NOT EXISTS gmsgs(id INTEGER PRIMARY KEY, group_id INTEGER, from_id INTEGER, text TEXT, created INTEGER, image TEXT, audio TEXT)`,
`CREATE TABLE IF NOT EXISTS images(id TEXT PRIMARY KEY, user_id INTEGER, mime TEXT, data BLOB, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS videos(id TEXT PRIMARY KEY, user_id INTEGER, mime TEXT, data BLOB, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS post_react(post_id INTEGER, user_id INTEGER, emoji TEXT, PRIMARY KEY(post_id,user_id))`,
`CREATE TABLE IF NOT EXISTS msg_react(kind TEXT, msg_id INTEGER, user_id INTEGER, emoji TEXT, PRIMARY KEY(kind,msg_id,user_id))`,
`CREATE TABLE IF NOT EXISTS stories(id INTEGER PRIMARY KEY, user_id INTEGER, image TEXT, text TEXT, bg TEXT, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS story_views(story_id INTEGER, user_id INTEGER, created INTEGER, PRIMARY KEY(story_id,user_id))`,
`CREATE TABLE IF NOT EXISTS notifs(id INTEGER PRIMARY KEY, user_id INTEGER, type TEXT, from_id INTEGER, ref INTEGER, created INTEGER, read INTEGER DEFAULT 0)`,
`CREATE TABLE IF NOT EXISTS pages(id INTEGER PRIMARY KEY, owner INTEGER, name TEXT, about TEXT DEFAULT '', avatar TEXT, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS page_follows(page_id INTEGER, user_id INTEGER, PRIMARY KEY(page_id,user_id))`,
`CREATE TABLE IF NOT EXISTS reports(id INTEGER PRIMARY KEY, reporter INTEGER, type TEXT, ref INTEGER, reason TEXT, created INTEGER, status TEXT DEFAULT 'open')`,
`CREATE TABLE IF NOT EXISTS blocks(user_id INTEGER, blocked_id INTEGER, PRIMARY KEY(user_id,blocked_id))`,
`CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)`,
`CREATE TABLE IF NOT EXISTS push_subs(id INTEGER PRIMARY KEY, user_id INTEGER, endpoint TEXT UNIQUE, p256dh TEXT, auth TEXT, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS saved(user_id INTEGER, post_id INTEGER, created INTEGER, PRIMARY KEY(user_id,post_id))`,
`CREATE TABLE IF NOT EXISTS audios(id TEXT PRIMARY KEY, user_id INTEGER, mime TEXT, data BLOB, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS listings(id INTEGER PRIMARY KEY, user_id INTEGER, title TEXT, price REAL, currency TEXT DEFAULT 'MAD', description TEXT DEFAULT '', city TEXT DEFAULT '', images TEXT, status TEXT DEFAULT 'open', created INTEGER)`,
`CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, user_id INTEGER, title TEXT, description TEXT DEFAULT '', place TEXT DEFAULT '', starts INTEGER, image TEXT, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS event_going(event_id INTEGER, user_id INTEGER, PRIMARY KEY(event_id,user_id))`,
];
const TABLES = ['users', 'sessions', 'friends', 'posts', 'likes', 'comments', 'dms', 'groups_', 'group_members', 'gmsgs', 'images', 'videos', 'post_react', 'msg_react', 'stories', 'story_views', 'notifs', 'pages', 'page_follows', 'reports', 'blocks', 'audios', 'listings', 'events', 'event_going', 'kv', 'push_subs', 'saved'];
const MIGRATE = [ // older local files from earlier versions
  'ALTER TABLE users ADD COLUMN avatar TEXT', 'ALTER TABLE users ADD COLUMN verified INTEGER DEFAULT 0', 'ALTER TABLE users ADD COLUMN last_seen INTEGER DEFAULT 0',
  'ALTER TABLE posts ADD COLUMN image TEXT', 'ALTER TABLE posts ADD COLUMN images TEXT', 'ALTER TABLE posts ADD COLUMN video TEXT', 'ALTER TABLE posts ADD COLUMN edited INTEGER DEFAULT 0', 'ALTER TABLE posts ADD COLUMN page_id INTEGER',
  'ALTER TABLE dms ADD COLUMN image TEXT', 'ALTER TABLE dms ADD COLUMN audio TEXT', 'ALTER TABLE gmsgs ADD COLUMN audio TEXT', 'ALTER TABLE users ADD COLUMN email TEXT', 'ALTER TABLE users ADD COLUMN is_admin INTEGER DEFAULT 0', 'ALTER TABLE users ADD COLUMN banned INTEGER DEFAULT 0', "ALTER TABLE users ADD COLUMN ban_reason TEXT DEFAULT ''", 'ALTER TABLE users ADD COLUMN email_verified INTEGER DEFAULT 0', 'ALTER TABLE users ADD COLUMN verify_req INTEGER DEFAULT 0', 'ALTER TABLE posts ADD COLUMN share TEXT', 'ALTER TABLE dms ADD COLUMN read INTEGER DEFAULT 0', 'ALTER TABLE gmsgs ADD COLUMN image TEXT',
  "ALTER TABLE groups_ ADD COLUMN description TEXT DEFAULT ''", 'ALTER TABLE groups_ ADD COLUMN public INTEGER DEFAULT 0', 'ALTER TABLE groups_ ADD COLUMN avatar TEXT', 'ALTER TABLE group_members ADD COLUMN last_read INTEGER DEFAULT 0',
];
SCHEMA.forEach((x) => db.exec(x));
if (!REMOTE) MIGRATE.forEach((x) => { try { db.exec(x); } catch (e) { /* exists */ } });

/* ---- optional persistence: every write is also sent to Turso (free SQLite in the cloud); on boot the data is loaded back ---- */
const enc = (v) => v == null ? { type: 'null' } : Buffer.isBuffer(v) || v instanceof Uint8Array ? { type: 'blob', base64: Buffer.from(v).toString('base64') } : typeof v === 'bigint' ? { type: 'integer', value: String(v) } : typeof v === 'number' ? (Number.isInteger(v) ? { type: 'integer', value: String(v) } : { type: 'float', value: v }) : typeof v === 'boolean' ? { type: 'integer', value: v ? '1' : '0' } : { type: 'text', value: String(v) };
const dec = (c) => !c || c.type === 'null' ? null : c.type === 'integer' ? Number(c.value) : c.type === 'float' ? Number(c.value) : c.type === 'blob' ? Buffer.from(c.base64 || '', 'base64') : c.value;
async function remote(stmts) {
  const body = { requests: [...stmts.map((s) => ({ type: 'execute', stmt: { sql: s.sql, args: (s.args || []).map(enc) } })), { type: 'close' }] };
  const r = await fetch(REMOTE_URL + '/v2/pipeline', { method: 'POST', headers: { Authorization: 'Bearer ' + REMOTE_TOKEN, 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  if (!r.ok) { const e = new Error('turso http ' + r.status); e.status = r.status; e.body = (await r.text()).slice(0, 200); throw e; }
  return (await r.json()).results;
}
const queue = []; let flushing = false, qErrors = 0;
async function flush() {
  if (flushing) return; flushing = true;
  while (queue.length) {
    const batch = []; let bytes = 0;
    while (queue.length && batch.length < 40 && bytes < 3e6) { const s = queue[0]; bytes += s.size; batch.push(queue.shift()); }
    for (let attempt = 0; ; attempt++) {
      try {
        const res = await remote(batch);
        res.slice(0, batch.length).forEach((x, i) => { if (x.type === 'error') console.error('turso stmt error:', (x.error && x.error.message) || '', batch[i].sql.slice(0, 60)); });
        qErrors = 0; break;
      } catch (e) {
        if (e.status && e.status >= 400 && e.status < 500 && e.status !== 429) { console.error('turso rejected batch', e.status, e.body); break; } // bad request/auth: skip, do not block forever
        qErrors++; console.error('turso unreachable, retrying', e.message);
        await new Promise((r) => setTimeout(r, Math.min(30000, 1000 * 2 ** Math.min(attempt, 5))));
      }
    }
  }
  flushing = false;
}
function enqueue(sql, args) {
  const size = args.reduce((n, a) => n + (a && a.length ? a.length : 8), sql.length);
  queue.push({ sql, args, size });
  if (queue.length > 20000) queue.splice(0, 5000);
  setImmediate(flush);
}
async function restoreFromRemote() {
  for (const x of SCHEMA) await remote([{ sql: x }]);
  for (const x of MIGRATE) { try { const r = await remote([{ sql: x }]); } catch (e) {} }
  let total = 0;
  for (const t of TABLES) {
    let last = 0;
    const page = ['images', 'videos', 'audios'].includes(t) ? 5 : 1500;
    for (;;) {
      const res = await remote([{ sql: `SELECT rowid AS _rid, * FROM ${t} WHERE rowid > ? ORDER BY rowid LIMIT ${page}`, args: [last] }]);
      const out = res[0];
      if (out.type === 'error') throw new Error('restore ' + t + ': ' + JSON.stringify(out.error));
      const { cols, rows } = out.response.result;
      if (!rows.length) break;
      const names = cols.map((c) => c.name).slice(1);
      const ins = db.prepare(`INSERT OR REPLACE INTO ${t}(${names.join(',')}) VALUES(${names.map(() => '?').join(',')})`);
      for (const row of rows) { ins.run(...row.slice(1).map(dec)); last = Number(dec(row[0])); total++; }
      if (rows.length < page) break;
    }
  }
  console.log('restored ' + total + ' rows from Turso');
}
const stCache = new Map();
const q = (sql) => {
  let st = stCache.get(sql); if (!st) { st = db.prepare(sql); stCache.set(sql, st); }
  const mut = /^\s*(INSERT|UPDATE|DELETE|REPLACE)/i.test(sql);
  return { get: (...a) => st.get(...a), all: (...a) => st.all(...a), run: (...a) => { const r = st.run(...a); if (REMOTE && mut) enqueue(sql, a); return r; } };
};
const hash = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const now = () => Date.now();
const clean = (s, n = 2000) => String(s || '').trim().slice(0, n);
const isAdminU = (u) => !!u && u.is_admin === 1;
const pub = (u) => u && { id: u.id, username: u.username, name: u.name, bio: u.bio, avatar: u.avatar || null, verified: !!u.verified || isAdminU(u) };
const EMOJIS = ['👍', '❤️', '😂', '😮', '😢', '🔥'];
const DAY = 86400000;
const IMG_LIMIT = 700 * 1024, IMG_PER_USER = 300, VID_LIMIT = 6 * 1024 * 1024, VID_PER_USER = 20;
const adminId = () => { const a = q('SELECT id FROM users WHERE is_admin=1 ORDER BY id LIMIT 1').get(); return a ? a.id : 0; };
const blocked = (a, b) => !!q('SELECT 1 FROM blocks WHERE (user_id=? AND blocked_id=?) OR (user_id=? AND blocked_id=?)').get(a, b, b, a);
const canDm = (a, b) => a !== b && !!q('SELECT 1 FROM users WHERE id=?').get(b) && !blocked(a, b);
const likeEsc = (t) => '%' + t.replace(/[%_\\]/g, '') + '%';
const vidOk = (id) => (id && /^[a-f0-9]{24}$/.test(id) && q('SELECT 1 FROM videos WHERE id=?').get(id)) ? id : null;
const audOk = (id) => (id && /^[a-f0-9]{24}$/.test(id) && q('SELECT 1 FROM audios WHERE id=?').get(id)) ? id : null;
const imgOk = (id) => (id && /^[a-f0-9]{24}$/.test(id) && q('SELECT 1 FROM images WHERE id=?').get(id)) ? id : null;

const app = express();
app.set('trust proxy', 1);
const server = http.createServer(app);
const io = new Server(server);
app.disable('x-powered-by');
app.use((req, res, next) => { res.set('X-Content-Type-Options', 'nosniff'); next(); });
app.use(express.json({ limit: '100kb' }));

// ---------- PWA files (served from here so only server.js + index.html need uploading) ----------
const PWA_PNG = {"icon-192.png": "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", "icon-512.png": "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", "icon-maskable-512.png": "iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAIAAAB7GkOtAAAYDklEQVR4nO3de7Sld1nY8ef3vnuf25yZM7dAgJAAFeQqIGkhEC2NBgGr2GosqazlKhSyVqUgWkEKFrCihlqwXEXAPyxyaRtZtWqwpVW5RqCiXBaUhQQJSALJzJzLnOve769/nJmQkAQmczn77P18Piv5IzOzst5k7/N+38vved9y4+UXBgD5NKPeAABGQwAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACApAQBISgAAkhIAgKQEACCp3qg3ANh5JUpEue3xX41ao9aRbRGjIACQRinRNFEjhoMYDOvmRsTJPX7TlP50tG20bdSI2olBBgIACTRtRNTN9bq+Vkop8wvNwsHeRQ+Mthe1Ril1dWXwlevr8rG6shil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0Oxd6F30wGh7XiF5dtQapdTVlcFXrq/Lx7rV5dKbKnN7omliaNorHQFgFyrRNFEiBoMYDuvmhuvRZ1nTlP50tG20vagWX+XVG/UGwB3VE88eKE30GytSzoGTd4Bd7s9NANjNalQvkYdzxRwAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAkJQAASQkAQFICAJCUAAAk9f8BnV9nfQzsM8YAAAAASUVORK5CYII="};
const PWA_SVG = "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 32 32\"><rect width=\"32\" height=\"32\" rx=\"9\" fill=\"#E8451E\"/><path d=\"M9.5 10.5h13l-9 10h9.5\" fill=\"none\" stroke=\"#fff\" stroke-width=\"3\" stroke-linecap=\"round\" stroke-linejoin=\"round\"/><circle cx=\"23.5\" cy=\"10.5\" r=\"1.8\" fill=\"#fff\"/></svg>";
const PWA_MANIFEST = "{\n \"name\": \"ZChat\",\n \"short_name\": \"ZChat\",\n \"start_url\": \"/\",\n \"scope\": \"/\",\n \"display\": \"standalone\",\n \"background_color\": \"#F6F1EA\",\n \"theme_color\": \"#E8451E\",\n \"lang\": \"ar\",\n \"dir\": \"rtl\",\n \"icons\": [\n  {\n   \"src\": \"/icon-192.png\",\n   \"sizes\": \"192x192\",\n   \"type\": \"image/png\"\n  },\n  {\n   \"src\": \"/icon-512.png\",\n   \"sizes\": \"512x512\",\n   \"type\": \"image/png\"\n  },\n  {\n   \"src\": \"/icon-maskable-512.png\",\n   \"sizes\": \"512x512\",\n   \"type\": \"image/png\",\n   \"purpose\": \"maskable\"\n  }\n ]\n}";
const PWA_SW = "const V = 'zchat-v5';\nself.addEventListener('push', (e) => { let d = {}; try { d = e.data.json(); } catch (x) {} e.waitUntil(self.registration.showNotification(d.title || 'ZChat', { body: d.body || '', icon: '/icon-192.png', badge: '/icon-192.png', tag: d.tag, data: { url: d.url || '/' } })); });\nself.addEventListener('notificationclick', (e) => { e.notification.close(); e.waitUntil(clients.matchAll({ type: 'window', includeUncontrolled: true }).then((l) => { for (const c of l) if ('focus' in c) return c.focus(); return clients.openWindow((e.notification.data && e.notification.data.url) || '/'); })); });\nself.addEventListener('install', (e) => { self.skipWaiting(); });\nself.addEventListener('activate', (e) => e.waitUntil(caches.keys().then((ks) => Promise.all(ks.filter((k) => k !== V).map((k) => caches.delete(k)))).then(() => self.clients.claim())));\nself.addEventListener('fetch', (e) => {\n  const r = e.request, u = new URL(r.url);\n  if (r.method !== 'GET' || u.origin !== location.origin || u.pathname.startsWith('/api') || u.pathname.startsWith('/socket.io') || u.pathname.startsWith('/vid/') || u.pathname.startsWith('/aud/')) return;\n  // app shell: network first, fall back to the last copy so the app opens offline\n  e.respondWith(fetch(r).then((res) => { if (res.ok && (u.pathname === '/' || u.pathname.match(/\\.(html|svg|png|webmanifest)$/) || u.pathname.startsWith('/img/'))) { const c = res.clone(); caches.open(V).then((ch) => ch.put(r, c)); } return res; }).catch(() => caches.match(r).then((m) => m || caches.match('/'))));\n});\n";
app.get('/manifest.webmanifest', (req, res) => res.type('application/manifest+json').send(PWA_MANIFEST));
app.get('/sw.js', (req, res) => res.set('Cache-Control', 'no-cache').type('application/javascript').send(PWA_SW));
app.get('/icon.svg', (req, res) => res.type('image/svg+xml').send(PWA_SVG));
app.get(/^\/(icon-192|icon-512|icon-maskable-512)\.png$/, (req, res) => res.set('Cache-Control', 'public, max-age=86400').type('image/png').send(Buffer.from(PWA_PNG[req.params[0] + '.png'], 'base64')));
app.use(express.static(path.join(__dirname, 'public')));

const online = new Map();
const isOnline = (id) => (online.get(id) || 0) > 0;
function emitTo(uid, ev, data) { io.to('u' + uid).emit(ev, data); }

function auth(req, res, next) {
  const t = (req.headers.authorization || '').replace('Bearer ', '');
  const s = q('SELECT user_id FROM sessions WHERE token=?').get(t);
  if (!s) return res.status(401).json({ error: 'غير مسجل' });
  const bu = q('SELECT banned FROM users WHERE id=?').get(s.user_id);
  if (!bu || bu.banned) return res.status(403).json({ error: 'الحساب محظور', banned: true });
  req.uid = s.user_id;
  next();
}
const newSession = (uid) => { const token = crypto.randomBytes(24).toString('hex'); q('INSERT INTO sessions VALUES(?,?)').run(token, uid); return token; };
// ---------- Spam protection: simple sliding-window rate limits ----------
const rlMap = new Map();
function rl(key, max, ms) {
  const t = Date.now(), a = (rlMap.get(key) || []).filter((x) => t - x < ms);
  if (a.length >= max) { rlMap.set(key, a); return false; }
  a.push(t); rlMap.set(key, a); return true;
}
setInterval(() => { const t = Date.now(); for (const [k, a] of rlMap) if (!a.length || t - a[a.length - 1] > 3600000) rlMap.delete(k); }, 600000).unref();
const limit = (name, max, ms) => (req, res, next) => {
  if (req.uid === adminId()) return next();
  if (rl(name + req.uid, max, ms)) return next();
  res.status(429).json({ error: 'بطيء شوية، كتبعث بزاف. جرب من بعد' });
};

function notify(to, type, from, ref = 0) {
  if (!to || to === from) return;
  q('INSERT INTO notifs(user_id,type,from_id,ref,created) VALUES(?,?,?,?,?)').run(to, type, from, ref, now());
  emitTo(to, 'notify', { type });
  if (!isOnline(to)) { const f = q('SELECT name FROM users WHERE id=?').get(from); pushUser(to, { title: f ? f.name : 'ZChat', body: PUSH_TXT[type] || 'إشعار جديد', tag: type }); }
}

// ---------- Accounts ----------
const attempts = new Map();
app.post('/api/signup', (req, res) => {
  if (!rl('su' + req.ip, 8, 3600000)) return res.status(429).json({ error: 'بزاف ديال الحسابات من نفس المكان، جرب من بعد' });
  const username = clean(req.body.username, 30).toLowerCase();
  const name = clean(req.body.name, 60) || username;
  const pw = String(req.body.password || '');
  if (!/^[a-z0-9_.]{3,30}$/.test(username)) return res.status(400).json({ error: 'اسم المستخدم: 3-30 حرف إنجليزي/أرقام/_ .' });
  if (pw.length < 6) return res.status(400).json({ error: 'كلمة المرور قصيرة (6 على الأقل)' });
  if (q('SELECT 1 FROM users WHERE username=?').get(username)) return res.status(400).json({ error: 'اسم المستخدم مستعمل' });
  const salt = crypto.randomBytes(16).toString('hex');
  const r = q('INSERT INTO users(username,name,pass,salt,created) VALUES(?,?,?,?,?)').run(username, name, hash(pw, salt), salt, now());
  res.json({ token: newSession(r.lastInsertRowid) });
});
app.post('/api/login', (req, res) => {
  const username = clean(req.body.username, 30).toLowerCase();
  const key = req.ip + username;
  const a = attempts.get(key) || { n: 0, t: now() };
  if (now() - a.t > 600000) { a.n = 0; a.t = now(); }
  if (a.n >= 10) return res.status(429).json({ error: 'محاولات كثيرة، عاود من بعد شوية' });
  const u = q('SELECT * FROM users WHERE username=?').get(username);
  if (u && u.banned) return res.status(403).json({ error: 'الحساب محظور' });
  if (!u || hash(String(req.body.password || ''), u.salt) !== u.pass) { a.n++; attempts.set(key, a); return res.status(400).json({ error: 'معلومات غلط' }); }
  res.json({ token: newSession(u.id) });
});
app.post('/api/logout', auth, (req, res) => { q('DELETE FROM sessions WHERE token=?').run((req.headers.authorization || '').replace('Bearer ', '')); res.json({ ok: true }); });
const claimTries = new Map();
app.post('/api/admin/claim', auth, (req, res) => {
  const k = req.uid + '|' + req.ip, t = claimTries.get(k) || { n: 0, t: now() };
  if (now() - t.t > 10 * 60 * 1000) { t.n = 0; t.t = now(); }
  if (t.n >= 5) return res.status(429).json({ error: 'محاولات كثيرة، تسنى 10 دقايق' });
  t.n++; claimTries.set(k, t);
  const given = Buffer.from(String(req.body.key || '')), real = Buffer.from(ADMIN_KEY);
  const ok = ADMIN_KEY.length >= 8 && given.length === real.length && crypto.timingSafeEqual(given, real);
  if (!ok) return res.status(403).json({ error: 'المفتاح غير صحيح' });
  q('UPDATE users SET is_admin=1 WHERE id=?').run(req.uid);
  res.json({ ok: true });
});
app.get('/api/me', auth, (req, res) => { const u = q('SELECT * FROM users WHERE id=?').get(req.uid); res.json({ ...pub(u), is_admin: isAdminU(u), email: u.email || '', email_verified: !!u.email_verified, verify_req: !!u.verify_req }); });
app.post('/api/admin/verify', auth, (req, res) => {
  const me = q('SELECT * FROM users WHERE id=?').get(req.uid);
  if (!isAdminU(me)) return res.status(403).json({ error: 'ممنوع' });
  const t = q('SELECT * FROM users WHERE id=?').get(+req.body.id);
  if (!t) return res.status(404).json({ error: 'ما كاينش' });
  q('UPDATE users SET verified=?, verify_req=0 WHERE id=?').run(req.body.verified ? 1 : 0, t.id);
  if (req.body.verified) notify(t.id, 'verified', req.uid);
  res.json({ ok: true });
});
app.put('/api/me', auth, (req, res) => {
  const av = req.body.avatar === null ? null : imgOk(req.body.avatar);
  if (req.body.avatar === undefined) q('UPDATE users SET name=?, bio=? WHERE id=?').run(clean(req.body.name, 60) || 'User', clean(req.body.bio, 300), req.uid);
  else q('UPDATE users SET name=?, bio=?, avatar=? WHERE id=?').run(clean(req.body.name, 60) || 'User', clean(req.body.bio, 300), av, req.uid);
  res.json({ ok: true });
});
app.post('/api/password', auth, (req, res) => {
  const u = q('SELECT * FROM users WHERE id=?').get(req.uid);
  if (hash(String(req.body.old || ''), u.salt) !== u.pass) return res.status(400).json({ error: 'كلمة المرور القديمة غلط' });
  const n = String(req.body.new || '');
  if (n.length < 6) return res.status(400).json({ error: 'كلمة المرور الجديدة قصيرة' });
  const salt = crypto.randomBytes(16).toString('hex');
  q('UPDATE users SET pass=?, salt=? WHERE id=?').run(hash(n, salt), salt, req.uid);
  res.json({ ok: true });
});
app.get('/api/users', auth, (req, res) => {
  const s = '%' + clean(req.query.q, 30).replace(/[%_]/g, '') + '%';
  res.json(q('SELECT * FROM users WHERE (username LIKE ? OR name LIKE ?) AND id!=? LIMIT 20').all(s, s, req.uid).map(pub));
});
function friendStatus(me, other) {
  const f = q('SELECT * FROM friends WHERE (a=? AND b=?) OR (a=? AND b=?)').get(me, other, other, me);
  if (!f) return 'none';
  if (f.status === 'accepted') return 'friends';
  return f.a === me ? 'sent' : 'received';
}
const friendIds = (uid) => q("SELECT CASE WHEN a=? THEN b ELSE a END id FROM friends WHERE (a=? OR b=?) AND status='accepted'").all(uid, uid, uid).map((r) => r.id);
app.get('/api/users/:id', auth, (req, res) => {
  const u = q('SELECT * FROM users WHERE id=?').get(+req.params.id);
  if (!u) return res.status(404).json({ error: 'ما كاينش' });
  const posts = q('SELECT * FROM posts WHERE user_id=? AND page_id IS NULL ORDER BY id DESC LIMIT 30').all(u.id).map((p) => postRow(p, req.uid));
  res.json({ ...pub(u), online: isOnline(u.id), last_seen: u.last_seen || 0, friendship: friendStatus(req.uid, u.id), friends: friendIds(u.id).length, blocked: !!q('SELECT 1 FROM blocks WHERE user_id=? AND blocked_id=?').get(req.uid, u.id), ...(req.uid === adminId() ? { is_banned: !!u.banned } : {}), posts });
});

// ---------- Images ----------
app.post('/api/upload', auth, limit('up',60,600000), express.raw({ type: ['image/jpeg', 'image/png', 'image/webp'], limit: IMG_LIMIT }), (req, res) => {
  const b = req.body;
  if (!Buffer.isBuffer(b) || b.length < 100) return res.status(400).json({ error: 'صورة غير صالحة' });
  const mime = req.headers['content-type'].split(';')[0];
  const okMagic = (mime === 'image/jpeg' && b[0] === 0xff && b[1] === 0xd8) || (mime === 'image/png' && b[0] === 0x89 && b[1] === 0x50) || (mime === 'image/webp' && b.slice(0, 4).toString() === 'RIFF' && b.slice(8, 12).toString() === 'WEBP');
  if (!okMagic) return res.status(400).json({ error: 'صورة غير صالحة' });
  if (q('SELECT COUNT(*) c FROM images WHERE user_id=?').get(req.uid).c >= IMG_PER_USER) return res.status(400).json({ error: 'وصلتي الحد الأقصى ديال الصور' });
  const id = crypto.randomBytes(12).toString('hex');
  q('INSERT INTO images VALUES(?,?,?,?,?)').run(id, req.uid, mime, b, now());
  res.json({ id });
});
app.use((err, req, res, next) => { if (err && err.type === 'entity.too.large') return res.status(413).json({ error: 'الصورة كبيرة بزاف' }); next(err); });
app.get('/img/:id', (req, res) => {
  if (!/^[a-f0-9]{24}$/.test(req.params.id)) return res.sendStatus(404);
  const r = q('SELECT mime,data FROM images WHERE id=?').get(req.params.id);
  if (!r) return res.sendStatus(404);
  res.set({ 'Content-Type': r.mime, 'Cache-Control': 'public, max-age=31536000, immutable' }).send(Buffer.from(r.data));
});

// ---------- Friends ----------
app.post('/api/friends/request', auth, limit('fr',40,3600000), (req, res) => {
  const o = +req.body.id;
  if (!o || o === req.uid || !q('SELECT 1 FROM users WHERE id=?').get(o)) return res.status(400).json({ error: 'خطأ' });
  const st = friendStatus(req.uid, o);
  if (st === 'received') { q("UPDATE friends SET status='accepted' WHERE a=? AND b=?").run(o, req.uid); notify(o, 'friend_accept', req.uid); }
  else if (st === 'none') { q("INSERT INTO friends VALUES(?,?,'pending')").run(req.uid, o); notify(o, 'friend_request', req.uid); }
  res.json({ ok: true });
});
app.post('/api/friends/accept', auth, (req, res) => {
  const o = +req.body.id;
  const r = q("UPDATE friends SET status='accepted' WHERE a=? AND b=? AND status='pending'").run(o, req.uid);
  if (r.changes) notify(o, 'friend_accept', req.uid);
  res.json({ ok: true });
});
app.post('/api/friends/remove', auth, (req, res) => {
  const o = +req.body.id;
  q('DELETE FROM friends WHERE (a=? AND b=?) OR (a=? AND b=?)').run(req.uid, o, o, req.uid);
  res.json({ ok: true });
});
app.get('/api/friends', auth, (req, res) => {
  const get = (ids) => ids.map((id) => { const u = q('SELECT * FROM users WHERE id=?').get(id); return { ...pub(u), online: isOnline(id), last_seen: u.last_seen || 0 }; });
  res.json({
    friends: get(friendIds(req.uid)),
    incoming: get(q("SELECT a id FROM friends WHERE b=? AND status='pending'").all(req.uid).map((r) => r.id)),
    outgoing: get(q("SELECT b id FROM friends WHERE a=? AND status='pending'").all(req.uid).map((r) => r.id)),
  });
});

// ---------- Posts ----------
const reactSummary = (pid, uid) => {
  const rows = q('SELECT emoji, COUNT(*) c FROM post_react WHERE post_id=? GROUP BY emoji ORDER BY c DESC').all(pid);
  const mine = q('SELECT emoji FROM post_react WHERE post_id=? AND user_id=?').get(pid, uid);
  return { list: rows.map((r) => ({ emoji: r.emoji, count: r.c })), total: rows.reduce((s, r) => s + r.c, 0), mine: mine ? mine.emoji : null };
};
const postImages = (p) => { try { const a = p.images ? JSON.parse(p.images) : null; if (Array.isArray(a)) return a; } catch (e) {} return p.image ? [p.image] : []; };
function postRow(p, uid) {
  const r = reactSummary(p.id, uid);
  return {
    id: p.id, user_id: p.user_id, text: p.text, image: p.image || null, images: postImages(p), video: p.video || null, edited: !!p.edited, created: p.created,
    author: pub(q('SELECT * FROM users WHERE id=?').get(p.user_id)),
    page: p.page_id ? (q('SELECT id,name,avatar FROM pages WHERE id=?').get(p.page_id) || null) : null,
    reactions: r.list, likes: r.total, mine: r.mine, liked: !!r.mine, saved: !!q('SELECT 1 FROM saved WHERE user_id=? AND post_id=?').get(uid, p.id), share: p.user_id === uid ? (p.share || null) : null,
    comments: q('SELECT c.*, u.name, u.avatar, u.username, (u.verified=1 OR u.is_admin=1) AS verified FROM comments c JOIN users u ON u.id=c.user_id WHERE post_id=? ORDER BY c.id').all(p.id).map((c) => ({ ...c, verified: !!c.verified })),
  };
}
app.get('/api/feed', auth, (req, res) => {
  const ids = [req.uid, ...friendIds(req.uid)];
  const before = +req.query.before || 9e15;
  const rows = q(`SELECT * FROM posts WHERE id<? AND ((page_id IS NULL AND user_id IN (${ids.map(() => '?').join(',')})) OR page_id IN (SELECT page_id FROM page_follows WHERE user_id=?) OR page_id IN (SELECT id FROM pages WHERE owner=?)) ORDER BY id DESC LIMIT 30`).all(before, ...ids, req.uid, req.uid);
  res.json(rows.map((p) => postRow(p, req.uid)));
});
app.post('/api/posts', auth, limit('post',10,600000), (req, res) => {
  const text = clean(req.body.text);
  let imgs = (Array.isArray(req.body.images) ? req.body.images : req.body.image ? [req.body.image] : []).map(imgOk).filter(Boolean).slice(0, 4);
  const video = vidOk(req.body.video);
  let pageId = null;
  if (req.body.page_id) {
    const pg = q('SELECT * FROM pages WHERE id=?').get(+req.body.page_id);
    if (!pg || pg.owner !== req.uid) return res.status(403).json({ error: 'ممنوع' });
    pageId = pg.id;
  }
  if (!text && !imgs.length && !video) return res.status(400).json({ error: 'فارغ' });
  const pr = q('INSERT INTO posts(user_id,text,image,images,video,page_id,created) VALUES(?,?,?,?,?,?,?)').run(req.uid, text, imgs[0] || null, JSON.stringify(imgs), video, pageId, now());
  mentions(text, req.uid, Number(pr.lastInsertRowid));
  res.json({ ok: true, id: Number(pr.lastInsertRowid) });
});
app.put('/api/posts/:id', auth, (req, res) => {
  const text = clean(req.body.text);
  const p = q('SELECT * FROM posts WHERE id=?').get(+req.params.id);
  if (!p || p.user_id !== req.uid) return res.status(403).json({ error: 'ممنوع' });
  if (!text && !postImages(p).length && !p.video) return res.status(400).json({ error: 'فارغ' });
  q('UPDATE posts SET text=?, edited=1 WHERE id=?').run(text, p.id);
  res.json({ ok: true });
});
function dropPost(id) { q('DELETE FROM posts WHERE id=?').run(id); q('DELETE FROM comments WHERE post_id=?').run(id); q('DELETE FROM post_react WHERE post_id=?').run(id); }
app.delete('/api/posts/:id', auth, (req, res) => {
  const p = q('SELECT user_id FROM posts WHERE id=?').get(+req.params.id);
  if (p && (p.user_id === req.uid || req.uid === adminId())) dropPost(+req.params.id);
  res.json({ ok: true });
});
app.delete('/api/comments/:id', auth, (req, res) => {
  const c = q('SELECT c.user_id, p.user_id owner FROM comments c JOIN posts p ON p.id=c.post_id WHERE c.id=?').get(+req.params.id);
  if (c && (c.user_id === req.uid || c.owner === req.uid || req.uid === adminId())) q('DELETE FROM comments WHERE id=?').run(+req.params.id);
  res.json({ ok: true });
});
function react(pid, uid, emoji) {
  const p = q('SELECT user_id FROM posts WHERE id=?').get(pid);
  if (!p) return;
  const cur = q('SELECT emoji FROM post_react WHERE post_id=? AND user_id=?').get(pid, uid);
  if (cur && cur.emoji === emoji) q('DELETE FROM post_react WHERE post_id=? AND user_id=?').run(pid, uid);
  else { q('INSERT OR REPLACE INTO post_react VALUES(?,?,?)').run(pid, uid, emoji); if (!cur) notify(p.user_id, 'react', uid, pid); }
}
app.post('/api/posts/:id/like', auth, (req, res) => { react(+req.params.id, req.uid, '❤️'); res.json({ ok: true }); });
app.post('/api/posts/:id/react', auth, (req, res) => {
  if (!EMOJIS.includes(req.body.emoji)) return res.status(400).json({ error: 'خطأ' });
  react(+req.params.id, req.uid, req.body.emoji);
  res.json({ ok: true });
});
app.post('/api/posts/:id/comments', auth, limit('cm',30,600000), (req, res) => {
  const text = clean(req.body.text, 500);
  const p = q('SELECT user_id FROM posts WHERE id=?').get(+req.params.id);
  if (!text || !p) return res.status(400).json({ error: 'فارغ' });
  q('INSERT INTO comments(post_id,user_id,text,created) VALUES(?,?,?,?)').run(+req.params.id, req.uid, text, now());
  notify(p.user_id, 'comment', req.uid, +req.params.id);
  mentions(text, req.uid, +req.params.id);
  res.json({ ok: true });
});

// ---------- Stories (24h) ----------
app.post('/api/stories', auth, limit('st',15,3600000), (req, res) => {
  const image = imgOk(req.body.image);
  const text = clean(req.body.text, 200);
  const bg = /^#[0-9a-fA-F]{6}$/.test(req.body.bg || '') ? req.body.bg : '#E8451E';
  if (!image && !text) return res.status(400).json({ error: 'فارغ' });
  q('INSERT INTO stories(user_id,image,text,bg,created) VALUES(?,?,?,?,?)').run(req.uid, image, text, bg, now());
  friendIds(req.uid).forEach((f) => emitTo(f, 'notify', { type: 'story' }));
  res.json({ ok: true });
});
app.get('/api/stories', auth, (req, res) => {
  const ids = [req.uid, ...friendIds(req.uid)];
  const rows = q(`SELECT * FROM stories WHERE user_id IN (${ids.map(() => '?').join(',')}) AND created>? ORDER BY id`).all(...ids, now() - DAY);
  const by = {};
  rows.forEach((s) => {
    const g = by[s.user_id] || (by[s.user_id] = { user: pub(q('SELECT * FROM users WHERE id=?').get(s.user_id)), stories: [] });
    g.stories.push({ id: s.id, image: s.image, text: s.text, bg: s.bg, created: s.created,
      seen: s.user_id === req.uid ? true : !!q('SELECT 1 FROM story_views WHERE story_id=? AND user_id=?').get(s.id, req.uid),
      views: s.user_id === req.uid ? q('SELECT COUNT(*) c FROM story_views WHERE story_id=?').get(s.id).c : undefined });
  });
  const groups = Object.values(by);
  groups.forEach((g) => { g.unseen = g.stories.some((s) => !s.seen); });
  groups.sort((a, b) => (a.user.id === req.uid ? -1 : b.user.id === req.uid ? 1 : (b.unseen - a.unseen)));
  res.json(groups);
});
app.post('/api/stories/:id/view', auth, (req, res) => {
  const s = q('SELECT user_id FROM stories WHERE id=?').get(+req.params.id);
  if (s && s.user_id !== req.uid && (friendIds(req.uid).includes(s.user_id))) q('INSERT OR IGNORE INTO story_views VALUES(?,?,?)').run(+req.params.id, req.uid, now());
  res.json({ ok: true });
});
app.get('/api/stories/:id/viewers', auth, (req, res) => {
  const s = q('SELECT user_id FROM stories WHERE id=?').get(+req.params.id);
  if (!s || s.user_id !== req.uid) return res.status(403).json({ error: 'ممنوع' });
  res.json(q('SELECT u.* FROM story_views v JOIN users u ON u.id=v.user_id WHERE v.story_id=? ORDER BY v.created DESC').all(+req.params.id).map(pub));
});
app.delete('/api/stories/:id', auth, (req, res) => { q('DELETE FROM stories WHERE id=? AND user_id=?').run(+req.params.id, req.uid); res.json({ ok: true }); });

// ---------- Notifications ----------
app.get('/api/notifications', auth, (req, res) => {
  const rows = q('SELECT * FROM notifs WHERE user_id=? ORDER BY id DESC LIMIT 60').all(req.uid);
  res.json({
    unread: q('SELECT COUNT(*) c FROM notifs WHERE user_id=? AND read=0').get(req.uid).c,
    items: rows.map((n) => ({ id: n.id, type: n.type, ref: n.ref, created: n.created, read: !!n.read, from: pub(q('SELECT * FROM users WHERE id=?').get(n.from_id)) })),
  });
});
app.post('/api/notifications/read', auth, (req, res) => { q('UPDATE notifs SET read=1 WHERE user_id=?').run(req.uid); res.json({ ok: true }); });

// ---------- Chat ----------
const withReacts = (kind, rows) => rows.map((m) => ({ ...m, reactions: q('SELECT user_id, emoji FROM msg_react WHERE kind=? AND msg_id=?').all(kind, m.id) }));
app.get('/api/dm/:id', auth, (req, res) => {
  const o = +req.params.id;
  const rows = q('SELECT * FROM dms WHERE (from_id=? AND to_id=?) OR (from_id=? AND to_id=?) ORDER BY id DESC LIMIT 100').all(req.uid, o, o, req.uid).reverse();
  res.json(withReacts('d', rows));
});
app.get('/api/groups', auth, (req, res) => { res.json(q('SELECT g.* FROM groups_ g JOIN group_members m ON m.group_id=g.id WHERE m.user_id=?').all(req.uid)); });
app.post('/api/groups', auth, limit('gr',10,3600000), (req, res) => {
  const name = clean(req.body.name, 60);
  if (!name) return res.status(400).json({ error: 'سمية المجموعة' });
  const allowed = new Set(friendIds(req.uid));
  const members = [...new Set([req.uid, ...(req.body.members || []).map(Number).filter((i) => allowed.has(i))])];
  const g = q('INSERT INTO groups_(name,owner,description,public) VALUES(?,?,?,?)').run(name, req.uid, clean(req.body.description, 300), req.body.public ? 1 : 0);
  const gid = Number(g.lastInsertRowid);
  members.forEach((m) => { q('INSERT INTO group_members(group_id,user_id) VALUES(?,?)').run(gid, m); if (m !== req.uid) notify(m, 'group_add', req.uid, gid); });
  res.json({ id: gid });
});
const inGroup = (g, u) => !!q('SELECT 1 FROM group_members WHERE group_id=? AND user_id=?').get(g, u);
app.get('/api/group/:id', auth, (req, res) => {
  const g = +req.params.id;
  if (!inGroup(g, req.uid)) return res.status(403).json({ error: 'ممنوع' });
  const rows = q('SELECT m.*, u.name, (u.verified=1 OR u.is_admin=1) AS fv FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE group_id=? ORDER BY m.id DESC LIMIT 100').all(g).reverse();
  res.json(withReacts('g', rows));
});

// ---------- Videos ----------
app.post('/api/upload-video', auth, limit('upv',10,3600000), express.raw({ type: ['video/mp4', 'video/webm', 'video/quicktime'], limit: VID_LIMIT }), (req, res) => {
  const b = req.body;
  if (!Buffer.isBuffer(b) || b.length < 1000) return res.status(400).json({ error: 'فيديو غير صالح' });
  const mime = req.headers['content-type'].split(';')[0];
  const ok = (mime !== 'video/webm' && b.slice(4, 8).toString() === 'ftyp') || (mime === 'video/webm' && b[0] === 0x1a && b[1] === 0x45 && b[2] === 0xdf && b[3] === 0xa3);
  if (!ok) return res.status(400).json({ error: 'فيديو غير صالح' });
  if (q('SELECT COUNT(*) c FROM videos WHERE user_id=?').get(req.uid).c >= VID_PER_USER) return res.status(400).json({ error: 'وصلتي الحد الأقصى ديال الفيديوهات' });
  const id = crypto.randomBytes(12).toString('hex');
  q('INSERT INTO videos VALUES(?,?,?,?,?)').run(id, req.uid, mime, b, now());
  res.json({ id });
});
app.get('/vid/:id', (req, res) => {
  if (!/^[a-f0-9]{24}$/.test(req.params.id)) return res.sendStatus(404);
  const r = q('SELECT mime,data FROM videos WHERE id=?').get(req.params.id);
  if (!r) return res.sendStatus(404);
  const data = Buffer.from(r.data), total = data.length;
  const m = /bytes=(\d*)-(\d*)/.exec(req.headers.range || '');
  const h = { 'Content-Type': r.mime, 'Accept-Ranges': 'bytes', 'Cache-Control': 'public, max-age=31536000, immutable' };
  if (m) {
    let a = m[1] === '' ? total - +m[2] : +m[1], z = m[1] !== '' && m[2] !== '' ? +m[2] : total - 1;
    if (a > z || a >= total) return res.status(416).set('Content-Range', 'bytes */' + total).end();
    z = Math.min(z, total - 1);
    return res.status(206).set({ ...h, 'Content-Range': `bytes ${a}-${z}/${total}`, 'Content-Length': z - a + 1 }).end(data.subarray(a, z + 1));
  }
  res.set({ ...h, 'Content-Length': total }).end(data);
});

// ---------- Voice notes ----------
app.post('/api/upload-audio', auth, limit('upa',40,600000), express.raw({ type: ['audio/webm', 'audio/ogg', 'audio/mp4', 'audio/mpeg', 'audio/aac', 'audio/x-m4a'], limit: 1536 * 1024 }), (req, res) => {
  const b = req.body;
  if (!Buffer.isBuffer(b) || b.length < 200) return res.status(400).json({ error: 'تسجيل غير صالح' });
  const mime = req.headers['content-type'].split(';')[0];
  if (q('SELECT COUNT(*) c FROM audios WHERE user_id=?').get(req.uid).c >= 300) return res.status(400).json({ error: 'وصلتي الحد الأقصى' });
  const id = crypto.randomBytes(12).toString('hex');
  q('INSERT INTO audios VALUES(?,?,?,?,?)').run(id, req.uid, mime, b, now());
  res.json({ id });
});
app.get('/aud/:id', (req, res) => {
  if (!/^[a-f0-9]{24}$/.test(req.params.id)) return res.sendStatus(404);
  const r = q('SELECT mime,data FROM audios WHERE id=?').get(req.params.id);
  if (!r) return res.sendStatus(404);
  const data = Buffer.from(r.data), total = data.length;
  const m = /bytes=(\d*)-(\d*)/.exec(req.headers.range || '');
  const h = { 'Content-Type': r.mime, 'Accept-Ranges': 'bytes', 'Cache-Control': 'public, max-age=31536000, immutable' };
  if (m) {
    let a = m[1] === '' ? total - +m[2] : +m[1], z = m[1] !== '' && m[2] !== '' ? +m[2] : total - 1;
    if (a > z || a >= total) return res.status(416).set('Content-Range', 'bytes */' + total).end();
    z = Math.min(z, total - 1);
    return res.status(206).set({ ...h, 'Content-Range': `bytes ${a}-${z}/${total}`, 'Content-Length': z - a + 1 }).end(data.subarray(a, z + 1));
  }
  res.set({ ...h, 'Content-Length': total }).end(data);
});

// ---------- Reels ----------
app.get('/api/reels', auth, (req, res) => {
  const before = +req.query.before || 9e15;
  const rows = q("SELECT * FROM posts WHERE video IS NOT NULL AND video!='' AND id<? ORDER BY id DESC LIMIT 40").all(before).filter((p) => !blocked(req.uid, p.user_id));
  res.json(rows.slice(0, 10).map((p) => postRow(p, req.uid)));
});

// ---------- Marketplace ----------
const listRow = (l, uid) => ({ id: l.id, user_id: l.user_id, title: l.title, price: l.price, currency: l.currency, description: l.description || '', city: l.city || '', images: postImages(l), status: l.status, created: l.created, seller: pub(q('SELECT * FROM users WHERE id=?').get(l.user_id)), mine: l.user_id === uid });
app.get('/api/market', auth, (req, res) => {
  const t = clean(req.query.q, 40);
  const rows = t ? q("SELECT * FROM listings WHERE (title LIKE ? OR description LIKE ?) ORDER BY id DESC LIMIT 60").all(likeEsc(t), likeEsc(t)) : q('SELECT * FROM listings ORDER BY id DESC LIMIT 60').all();
  res.json(rows.filter((l) => !blocked(req.uid, l.user_id)).map((l) => listRow(l, req.uid)));
});
app.post('/api/market', auth, limit('mk',10,3600000), (req, res) => {
  const title = clean(req.body.title, 80), price = Number(req.body.price);
  if (title.length < 2) return res.status(400).json({ error: 'كتب سمية المنتج' });
  if (!(price >= 0) || price > 1e9) return res.status(400).json({ error: 'الثمن غير صالح' });
  if (q("SELECT COUNT(*) c FROM listings WHERE user_id=? AND status='open'").get(req.uid).c >= 30) return res.status(400).json({ error: 'الحد الأقصى 30 إعلان مفتوح' });
  const imgs = (Array.isArray(req.body.images) ? req.body.images : []).map(imgOk).filter(Boolean).slice(0, 4);
  const r = q('INSERT INTO listings(user_id,title,price,currency,description,city,images,created) VALUES(?,?,?,?,?,?,?,?)').run(req.uid, title, price, 'MAD', clean(req.body.description, 800), clean(req.body.city, 40), JSON.stringify(imgs), now());
  res.json({ id: Number(r.lastInsertRowid) });
});
app.put('/api/market/:id', auth, (req, res) => {
  const l = q('SELECT * FROM listings WHERE id=?').get(+req.params.id);
  if (!l || l.user_id !== req.uid) return res.status(403).json({ error: 'ممنوع' });
  q('UPDATE listings SET status=? WHERE id=?').run(req.body.status === 'sold' ? 'sold' : 'open', l.id);
  res.json({ ok: true });
});
app.delete('/api/market/:id', auth, (req, res) => {
  const l = q('SELECT user_id FROM listings WHERE id=?').get(+req.params.id);
  if (l && (l.user_id === req.uid || req.uid === adminId())) q('DELETE FROM listings WHERE id=?').run(+req.params.id);
  res.json({ ok: true });
});

// ---------- Events + memories ----------
const eventRow = (e, uid) => ({ id: e.id, title: e.title, description: e.description || '', place: e.place || '', starts: e.starts, image: e.image || null, mine: e.user_id === uid, host: pub(q('SELECT * FROM users WHERE id=?').get(e.user_id)),
  going: q('SELECT COUNT(*) c FROM event_going WHERE event_id=?').get(e.id).c, i_go: !!q('SELECT 1 FROM event_going WHERE event_id=? AND user_id=?').get(e.id, uid) });
app.get('/api/events', auth, (req, res) => {
  const from = now() - 6 * 3600 * 1000;
  res.json(q('SELECT * FROM events WHERE starts>? ORDER BY starts LIMIT 50').all(from).filter((e) => !blocked(req.uid, e.user_id)).map((e) => eventRow(e, req.uid)));
});
app.post('/api/events', auth, limit('ev',10,3600000), (req, res) => {
  const title = clean(req.body.title, 80), starts = Number(req.body.starts);
  if (title.length < 2) return res.status(400).json({ error: 'كتب سمية الحدث' });
  if (!(starts > now() - 3600 * 1000) || starts > now() + 3 * 365 * 864e5) return res.status(400).json({ error: 'التاريخ غير صالح' });
  if (q('SELECT COUNT(*) c FROM events WHERE user_id=? AND starts>?').get(req.uid, now()).c >= 20) return res.status(400).json({ error: 'الحد الأقصى 20 حدث' });
  const r = q('INSERT INTO events(user_id,title,description,place,starts,image,created) VALUES(?,?,?,?,?,?,?)').run(req.uid, title, clean(req.body.description, 600), clean(req.body.place, 80), starts, imgOk(req.body.image), now());
  q('INSERT OR IGNORE INTO event_going VALUES(?,?)').run(Number(r.lastInsertRowid), req.uid);
  res.json({ id: Number(r.lastInsertRowid) });
});
app.post('/api/events/:id/going', auth, (req, res) => {
  const e = q('SELECT * FROM events WHERE id=?').get(+req.params.id);
  if (!e) return res.status(404).json({ error: 'ما كاينش' });
  if (q('SELECT 1 FROM event_going WHERE event_id=? AND user_id=?').get(e.id, req.uid)) q('DELETE FROM event_going WHERE event_id=? AND user_id=?').run(e.id, req.uid);
  else q('INSERT INTO event_going VALUES(?,?)').run(e.id, req.uid);
  res.json({ ok: true });
});
app.delete('/api/events/:id', auth, (req, res) => {
  const e = q('SELECT user_id FROM events WHERE id=?').get(+req.params.id);
  if (e && (e.user_id === req.uid || req.uid === adminId())) { q('DELETE FROM events WHERE id=?').run(+req.params.id); q('DELETE FROM event_going WHERE event_id=?').run(+req.params.id); }
  res.json({ ok: true });
});
app.get('/api/memories', auth, (req, res) => { // my own posts from this day in earlier years
  const tz = Number(req.query.tz) || 0, d = new Date(now() + tz * 60000), md = (t) => { const x = new Date(t + tz * 60000); return x.getUTCMonth() + '-' + x.getUTCDate(); };
  const key = d.getUTCMonth() + '-' + d.getUTCDate(), yr = d.getUTCFullYear();
  const rows = q('SELECT * FROM posts WHERE user_id=? AND page_id IS NULL ORDER BY id DESC LIMIT 3000').all(req.uid).filter((p) => md(p.created) === key && new Date(p.created + tz * 60000).getUTCFullYear() < yr);
  res.json(rows.slice(0, 5).map((p) => ({ ...postRow(p, req.uid), years: yr - new Date(p.created + tz * 60000).getUTCFullYear() })));
});

// ---------- Friend suggestions (mutual friends) ----------
app.get('/api/suggestions', auth, (req, res) => {
  const mine = new Set(friendIds(req.uid)), cnt = new Map();
  mine.forEach((f) => friendIds(f).forEach((o) => { if (o !== req.uid && !mine.has(o)) cnt.set(o, (cnt.get(o) || 0) + 1); }));
  let list = [...cnt.entries()].filter(([id]) => friendStatus(req.uid, id) === 'none' && !blocked(req.uid, id)).sort((a, b) => b[1] - a[1]).slice(0, 12).map(([id, mutual]) => ({ ...pub(q('SELECT * FROM users WHERE id=?').get(id)), mutual }));
  if (list.length < 6) { // few friends yet: fill with newest people
    const have = new Set(list.map((u) => u.id));
    q('SELECT * FROM users WHERE id!=? ORDER BY id DESC LIMIT 40').all(req.uid).forEach((u) => { if (list.length < 8 && !have.has(u.id) && !mine.has(u.id) && friendStatus(req.uid, u.id) === 'none' && !blocked(req.uid, u.id)) list.push({ ...pub(u), mutual: 0 }); });
  }
  res.json(list);
});

// ---------- Google sign-in (optional) ----------
const GOOGLE_ID = process.env.GOOGLE_CLIENT_ID || '';
app.get('/api/config', (req, res) => res.json({ google: GOOGLE_ID || null, mail: MAIL_ON }));
app.post('/api/google', async (req, res) => {
  if (!rl('go' + req.ip, 20, 3600000)) return res.status(429).json({ error: 'محاولات كثيرة' });
  if (!GOOGLE_ID) return res.status(400).json({ error: 'Google غير مفعل' });
  try {
    const r = await fetch('https://oauth2.googleapis.com/tokeninfo?id_token=' + encodeURIComponent(clean(req.body.credential, 4000)));
    const g = await r.json();
    if (!r.ok || g.aud !== GOOGLE_ID || !(g.email_verified === 'true' || g.email_verified === true) || !g.email) return res.status(401).json({ error: 'فشل الدخول بـ Google' });
    const email = String(g.email).toLowerCase();
    let u = q('SELECT * FROM users WHERE email=?').get(email);
    if (!u) {
      let base = email.split('@')[0].toLowerCase().replace(/[^a-z0-9_.]/g, '').slice(0, 20); if (base.length < 3) base = 'user' + base;
      let un = base, i = 0; while (q('SELECT 1 FROM users WHERE username=?').get(un)) un = base + (++i);
      const salt = crypto.randomBytes(16).toString('hex');
      const ins = q('INSERT INTO users(username,name,pass,salt,created,email,email_verified) VALUES(?,?,?,?,?,?,1)').run(un, clean(g.name, 60) || un, hash(crypto.randomBytes(24).toString('hex'), salt), salt, now(), email);
      u = q('SELECT * FROM users WHERE id=?').get(ins.lastInsertRowid);
    }
    if (u.banned) return res.status(403).json({ error: 'الحساب محظور' });
    if (!u.email_verified) q('UPDATE users SET email_verified=1 WHERE id=?').run(u.id);
    res.json({ token: newSession(u.id) });
  } catch (e) { res.status(502).json({ error: 'تعذر الاتصال بـ Google' }); }
});

// ---------- Web Push (VAPID, pure node:crypto) ----------
const b64u = (b) => Buffer.from(b).toString('base64url');
let vapidCache = null, pushSubject = process.env.VAPID_SUBJECT || '';
function vapid() {
  if (vapidCache) return vapidCache;
  let r = q("SELECT v FROM kv WHERE k='vapid'").get();
  if (!r) {
    const { publicKey, privateKey } = crypto.generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
    const v = JSON.stringify({ pub: b64u(publicKey.export({ type: 'spki', format: 'der' }).subarray(-65)), priv: privateKey.export({ type: 'pkcs8', format: 'der' }).toString('base64') });
    q("INSERT OR REPLACE INTO kv VALUES('vapid',?)").run(v); r = { v };
  }
  const o = JSON.parse(r.v); o.key = crypto.createPrivateKey({ key: Buffer.from(o.priv, 'base64'), format: 'der', type: 'pkcs8' });
  return (vapidCache = o);
}
const pushOk = (u) => { try { const x = new URL(u); if (process.env.PUSH_TEST_ALLOW_HTTP === '1') return true; return x.protocol === 'https:' && /(^|\.)(googleapis\.com|mozilla\.com|windows\.com|apple\.com)$/.test(x.hostname); } catch (e) { return false; } };
function vapidAuth(endpoint) {
  const v = vapid(), h = b64u(JSON.stringify({ typ: 'JWT', alg: 'ES256' })), c = b64u(JSON.stringify({ aud: new URL(endpoint).origin, exp: Math.floor(Date.now() / 1000) + 12 * 3600, sub: pushSubject || 'mailto:admin@example.com' }));
  const sig = crypto.sign('sha256', Buffer.from(h + '.' + c), { key: v.key, dsaEncoding: 'ieee-p1363' });
  return `vapid t=${h}.${c}.${b64u(sig)}, k=${v.pub}`;
}
function encryptPush(sub, payload) { // RFC 8291, aes128gcm
  const ua = Buffer.from(sub.p256dh, 'base64url'), authS = Buffer.from(sub.auth, 'base64url');
  const ecdh = crypto.createECDH('prime256v1'); ecdh.generateKeys();
  const as = ecdh.getPublicKey(), secret = ecdh.computeSecret(ua), salt = crypto.randomBytes(16);
  const prk = Buffer.from(crypto.hkdfSync('sha256', secret, authS, Buffer.concat([Buffer.from('WebPush: info\0'), ua, as]), 32));
  const cek = Buffer.from(crypto.hkdfSync('sha256', prk, salt, Buffer.from('Content-Encoding: aes128gcm\0'), 16));
  const nonce = Buffer.from(crypto.hkdfSync('sha256', prk, salt, Buffer.from('Content-Encoding: nonce\0'), 12));
  const c = crypto.createCipheriv('aes-128-gcm', cek, nonce);
  const ct = Buffer.concat([c.update(Buffer.concat([Buffer.from(payload), Buffer.from([2])])), c.final(), c.getAuthTag()]);
  const hdr = Buffer.alloc(21); salt.copy(hdr, 0); hdr.writeUInt32BE(4096, 16); hdr[20] = 65;
  return Buffer.concat([hdr, as, ct]);
}
async function pushOne(sub, data) {
  try {
    if (!pushOk(sub.endpoint)) return;
    const r = await fetch(sub.endpoint, { method: 'POST', headers: { 'Content-Encoding': 'aes128gcm', 'Content-Type': 'application/octet-stream', TTL: '86400', Urgency: 'normal', Authorization: vapidAuth(sub.endpoint) }, body: encryptPush(sub, JSON.stringify(data)), signal: AbortSignal.timeout(8000) });
    if (r.status === 404 || r.status === 410) q('DELETE FROM push_subs WHERE id=?').run(sub.id);
    else if (!r.ok) console.error('push', r.status);
  } catch (e) { console.error('push error', e.message); }
}
function pushUser(uid, data) { // only when the user has no open app
  if (!uid || isOnline(uid)) return;
  q('SELECT * FROM push_subs WHERE user_id=?').all(uid).forEach((s) => pushOne(s, { url: '/', ...data }));
}
const PUSH_TXT = { friend_request: 'بعت ليك طلب صداقة', friend_accept: 'قبل طلب الصداقة ديالك', react: 'تفاعل مع المنشور ديالك', comment: 'علق على المنشور ديالك', verified: 'وثق الحساب ديالك', group_add: 'ضافك لمجموعة', group_join: 'دخل لمجموعتك', page_follow: 'تبع الصفحة ديالك', mention: 'ذكرك فمنشور', report: 'بلاغ جديد', verify_req: 'طلب شارة زرقاء' };
app.get('/api/push/key', auth, (req, res) => { pushSubject = pushSubject || 'https://' + req.get('host'); res.json({ key: vapid().pub }); });
app.post('/api/push/subscribe', auth, (req, res) => {
  const e = clean(req.body.endpoint, 700), k = req.body.keys || {};
  if (!pushOk(e) || typeof k.p256dh !== 'string' || typeof k.auth !== 'string' || Buffer.from(k.p256dh, 'base64url').length !== 65 || Buffer.from(k.auth, 'base64url').length < 8 || k.auth.length > 40) return res.status(400).json({ error: 'اشتراك غير صالح' });
  q('INSERT OR REPLACE INTO push_subs(endpoint,user_id,p256dh,auth,created) VALUES(?,?,?,?,?)').run(e, req.uid, k.p256dh, k.auth, now());
  const old = q('SELECT id FROM push_subs WHERE user_id=? ORDER BY id DESC').all(req.uid).slice(5);
  old.forEach((o) => q('DELETE FROM push_subs WHERE id=?').run(o.id));
  res.json({ ok: true });
});
app.post('/api/push/unsubscribe', auth, (req, res) => { q('DELETE FROM push_subs WHERE endpoint=? AND user_id=?').run(clean(req.body.endpoint, 700), req.uid); res.json({ ok: true }); });

// ---------- Hashtags, mentions ----------
function mentions(text, from, postId) {
  const seen = new Set();
  for (const m of String(text).matchAll(/@([a-zA-Z0-9_.]{3,30})/g)) {
    const un = m[1].toLowerCase().replace(/\.+$/, ''); if (seen.has(un) || seen.size >= 5) continue; seen.add(un);
    const u = q('SELECT id FROM users WHERE username=?').get(un);
    if (u && !blocked(from, u.id)) notify(u.id, 'mention', from, postId);
  }
}
const visibleSQL = (uid) => { const ids = [uid, ...friendIds(uid)]; return { sql: `((page_id IS NULL AND user_id IN (${ids.map(() => '?').join(',')})) OR page_id IS NOT NULL)`, args: ids }; };
app.get('/api/tags/:tag', auth, (req, res) => {
  const tag = String(req.params.tag).replace(/[^\p{L}\p{N}_]/gu, '').slice(0, 40);
  if (!tag) return res.json([]);
  const v = visibleSQL(req.uid), re = new RegExp('#' + tag + '(?![\\p{L}\\p{N}_])', 'iu');
  res.json(q(`SELECT * FROM posts WHERE text LIKE ? AND ${v.sql} ORDER BY id DESC LIMIT 100`).all('%#' + likeEsc(tag).replace(/^%|%$/g, '') + '%', ...v.args).filter((p) => re.test(p.text)).slice(0, 40).map((p) => postRow(p, req.uid)));
});
app.get('/api/trending', auth, (req, res) => {
  const v = visibleSQL(req.uid), c = new Map();
  q(`SELECT text FROM posts WHERE text LIKE '%#%' AND created>? AND ${v.sql} ORDER BY id DESC LIMIT 400`).all(now() - 14 * 864e5, ...v.args).forEach((p) => { new Set([...p.text.matchAll(/#([\p{L}\p{N}_]{2,40})/gu)].map((m) => m[1].toLowerCase())).forEach((t) => c.set(t, (c.get(t) || 0) + 1)); });
  res.json([...c.entries()].sort((a, b) => b[1] - a[1]).slice(0, 10).map(([tag, n]) => ({ tag, n })));
});

// ---------- Save posts + share by link ----------
app.post('/api/posts/:id/save', auth, (req, res) => {
  const id = +req.params.id;
  if (!q('SELECT 1 FROM posts WHERE id=?').get(id)) return res.status(404).json({ error: 'ما كاينش' });
  if (q('SELECT 1 FROM saved WHERE user_id=? AND post_id=?').get(req.uid, id)) { q('DELETE FROM saved WHERE user_id=? AND post_id=?').run(req.uid, id); res.json({ saved: false }); }
  else { q('INSERT INTO saved VALUES(?,?,?)').run(req.uid, id, now()); res.json({ saved: true }); }
});
app.get('/api/saved', auth, (req, res) => {
  res.json(q('SELECT p.* FROM saved s JOIN posts p ON p.id=s.post_id WHERE s.user_id=? ORDER BY s.created DESC LIMIT 100').all(req.uid).filter((p) => !blocked(req.uid, p.user_id)).map((p) => postRow(p, req.uid)));
});
app.post('/api/posts/:id/share', auth, (req, res) => {
  const p = q('SELECT * FROM posts WHERE id=?').get(+req.params.id);
  if (!p || p.user_id !== req.uid) return res.status(403).json({ error: 'ممنوع' });
  if (req.body.revoke) { q('UPDATE posts SET share=NULL WHERE id=?').run(p.id); return res.json({ token: null }); }
  const t = p.share || crypto.randomBytes(8).toString('hex');
  q('UPDATE posts SET share=? WHERE id=?').run(t, p.id);
  res.json({ token: t });
});
app.get('/api/shared/:token', auth, (req, res) => {
  const t = String(req.params.token);
  const p = /^[a-f0-9]{16}$/.test(t) ? q('SELECT * FROM posts WHERE share=?').get(t) : null;
  if (!p || blocked(req.uid, p.user_id)) return res.status(404).json({ error: 'الرابط غير صالح أو تلغى' });
  res.json(postRow(p, req.uid));
});
let indexHtml = null;
app.get('/p/:token', (req, res) => { // the app opens the post after login; link previews only show generic text on purpose
  if (!indexHtml) indexHtml = fs.readFileSync(path.join(__dirname, 'public', 'index.html'), 'utf8').replace('<title>ZChat</title>', '<title>ZChat</title>\n<meta property="og:title" content="منشور على ZChat"><meta property="og:description" content="سجل الدخول باش تشوف المنشور"><meta property="og:image" content="/icon-512.png">');
  res.type('html').send(indexHtml);
});

// ---------- Verified badge by request ----------
app.post('/api/verify-request', auth, (req, res) => {
  const u = q('SELECT * FROM users WHERE id=?').get(req.uid);
  if (u.verified || isAdminU(u)) return res.status(400).json({ error: 'الحساب موثق' });
  if (MAIL_ON && !u.email_verified) return res.status(400).json({ error: 'أكد البريد ديالك الأول' });
  if (!u.verify_req) { q('UPDATE users SET verify_req=1 WHERE id=?').run(u.id); notify(adminId(), 'verify_req', u.id, 0); }
  res.json({ ok: true });
});
app.get('/api/admin/verify-requests', auth, (req, res) => { if (!isAdminReq(req, res)) return; res.json(q('SELECT * FROM users WHERE verify_req=1 ORDER BY id LIMIT 50').all().map((u) => ({ ...pub(u), email: u.email || '', email_verified: !!u.email_verified }))); });
app.post('/api/admin/verify-requests/:id', auth, (req, res) => {
  if (!isAdminReq(req, res)) return;
  const u = q('SELECT * FROM users WHERE id=?').get(+req.params.id);
  if (!u) return res.status(404).json({ error: 'ما كاينش' });
  q('UPDATE users SET verify_req=0, verified=? WHERE id=?').run(req.body.approve ? 1 : u.verified, u.id);
  if (req.body.approve) notify(u.id, 'verified', req.uid);
  res.json({ ok: true });
});

// ---------- Admin: ban / unban ----------
app.post('/api/admin/ban', auth, (req, res) => {
  if (!isAdminReq(req, res)) return;
  const u = q('SELECT * FROM users WHERE id=?').get(+req.body.id);
  if (!u) return res.status(404).json({ error: 'ما كاينش' });
  if (isAdminU(u)) return res.status(400).json({ error: 'ما كيتحظرش الأدمين' });
  const ban = req.body.banned ? 1 : 0;
  q('UPDATE users SET banned=?, ban_reason=? WHERE id=?').run(ban, ban ? clean(req.body.reason, 200) : '', u.id);
  if (ban) { q('DELETE FROM sessions WHERE user_id=?').run(u.id); q('DELETE FROM push_subs WHERE user_id=?').run(u.id); io.in('u' + u.id).disconnectSockets(true); }
  res.json({ ok: true });
});
app.get('/api/admin/users', auth, (req, res) => {
  if (!isAdminReq(req, res)) return;
  const t = clean(req.query.q, 40), rows = req.query.banned ? q('SELECT * FROM users WHERE banned=1 ORDER BY id DESC LIMIT 50').all() : t.length >= 2 ? q('SELECT * FROM users WHERE username LIKE ? OR name LIKE ? ORDER BY id DESC LIMIT 30').all(likeEsc(t), likeEsc(t)) : [];
  res.json(rows.map((u) => ({ ...pub(u), banned: !!u.banned, ban_reason: u.ban_reason || '', created: u.created })));
});

// ---------- Email verification (optional, via Brevo free API; the sender is the owner's own verified address) ----------
const MAIL_KEY = process.env.BREVO_API_KEY || '', MAIL_FROM = process.env.MAIL_FROM || '', MAIL_ON = !!(MAIL_KEY && MAIL_FROM);
const mailCodes = new Map();
async function sendMail(to, subject, html) {
  const r = await fetch(process.env.BREVO_URL || 'https://api.brevo.com/v3/smtp/email', { method: 'POST', headers: { 'api-key': MAIL_KEY, 'content-type': 'application/json', accept: 'application/json' }, body: JSON.stringify({ sender: { name: process.env.MAIL_FROM_NAME || 'ZChat', email: MAIL_FROM }, to: [{ email: to }], subject, htmlContent: html }), signal: AbortSignal.timeout(10000) });
  if (!r.ok) throw new Error('mail ' + r.status);
}
app.post('/api/email/start', auth, async (req, res) => {
  if (!MAIL_ON) return res.status(400).json({ error: 'البريد غير مفعل فهاد السيرفر' });
  const email = clean(req.body.email, 120).toLowerCase();
  if (!/^[^\s@]{1,64}@[^\s@]+\.[^\s@]{2,}$/.test(email)) return res.status(400).json({ error: 'بريد غير صالح' });
  if (!rl('mail' + req.uid, 4, 3600000)) return res.status(429).json({ error: 'بزاف ديال الطلبات، جرب من بعد ساعة' });
  const other = q('SELECT id FROM users WHERE email=? AND id!=?').get(email, req.uid);
  if (other) return res.status(400).json({ error: 'هاد البريد مستعمل فحساب آخر' });
  const code = String(crypto.randomInt(0, 1000000)).padStart(6, '0');
  mailCodes.set(req.uid, { email, code, exp: now() + 10 * 60000, tries: 0 });
  try { await sendMail(email, 'رمز التأكيد ديال ZChat', `<div dir="rtl" style="font-family:sans-serif"><p>رمز التأكيد ديالك:</p><p style="font-size:28px;font-weight:bold;letter-spacing:4px">${code}</p><p>كيصلح 10 دقايق. إلا ما طلبتيهش، تجاهل هاد الرسالة.</p></div>`); }
  catch (e) { mailCodes.delete(req.uid); console.error(e.message); return res.status(502).json({ error: 'ما قدرناش نصيفطو الرسالة' }); }
  res.json({ ok: true });
});
app.post('/api/email/verify', auth, (req, res) => {
  const c = mailCodes.get(req.uid);
  if (!c || c.exp < now()) return res.status(400).json({ error: 'الرمز سالا، عاود طلبو' });
  if (++c.tries > 5) { mailCodes.delete(req.uid); return res.status(429).json({ error: 'محاولات كثيرة، عاود طلب رمز جديد' }); }
  const a = Buffer.from(String(req.body.code || '')), b = Buffer.from(c.code);
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return res.status(400).json({ error: 'الرمز غلط' });
  if (q('SELECT 1 FROM users WHERE email=? AND id!=?').get(c.email, req.uid)) return res.status(400).json({ error: 'هاد البريد مستعمل فحساب آخر' });
  q('UPDATE users SET email=?, email_verified=1 WHERE id=?').run(c.email, req.uid);
  mailCodes.delete(req.uid); res.json({ ok: true });
});

// ---------- TURN for calls (optional; free no-card Metered account, or any TURN you already have) ----------
let turnCache = { t: 0, list: [] };
async function iceServers() {
  const base = [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
  const app_ = process.env.METERED_APP || '', key = process.env.METERED_KEY || '';
  if (app_ && key && /^[a-z0-9-]{2,60}$/i.test(app_)) {
    if (Date.now() - turnCache.t > 20 * 60000) {
      try { const r = await fetch(`https://${app_}.metered.live/api/v1/turn/credentials?apiKey=${encodeURIComponent(key)}`, { signal: AbortSignal.timeout(6000) }); const j = await r.json(); if (r.ok && Array.isArray(j)) turnCache = { t: Date.now(), list: j }; } catch (e) { console.error('turn fetch', e.message); }
    }
    return [...base, ...turnCache.list];
  }
  if (process.env.TURN_URL && process.env.TURN_USER) return [...base, { urls: process.env.TURN_URL.split(',').map((x) => x.trim()), username: process.env.TURN_USER, credential: process.env.TURN_PASS || '' }];
  return base;
}
app.get('/api/ice', auth, async (req, res) => res.json({ iceServers: await iceServers(), turn: !!(process.env.METERED_APP && process.env.METERED_KEY) || !!process.env.TURN_URL }));

// ---------- Threads (chat list) ----------
app.get('/api/threads', auth, (req, res) => {
  const me = req.uid;
  const partners = q('SELECT DISTINCT CASE WHEN from_id=? THEN to_id ELSE from_id END id FROM dms WHERE from_id=? OR to_id=?').all(me, me, me).map((r) => r.id);
  const fr = new Set(friendIds(me));
  const items = [];
  [...new Set([...fr, ...partners])].forEach((id) => {
    const u = q('SELECT * FROM users WHERE id=?').get(id);
    if (!u || blocked(me, id)) return;
    const last = q('SELECT * FROM dms WHERE (from_id=? AND to_id=?) OR (from_id=? AND to_id=?) ORDER BY id DESC LIMIT 1').get(me, id, id, me);
    if (!fr.has(id) && !last) return;
    items.push({ type: 'dm', key: 'd' + id, ...pub(u), online: isOnline(id), last_seen: u.last_seen || 0, friend: fr.has(id), last: last || null, unread: q('SELECT COUNT(*) c FROM dms WHERE from_id=? AND to_id=? AND read=0').get(id, me).c });
  });
  q('SELECT g.*, m.last_read FROM groups_ g JOIN group_members m ON m.group_id=g.id WHERE m.user_id=?').all(me).forEach((g) => {
    const last = q('SELECT m.*, u.name FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE group_id=? ORDER BY m.id DESC LIMIT 1').get(g.id);
    items.push({ type: 'group', key: 'g' + g.id, id: g.id, name: g.name, username: 'g' + g.id, public: !!g.public, last: last || null, unread: q('SELECT COUNT(*) c FROM gmsgs WHERE group_id=? AND id>? AND from_id!=?').get(g.id, g.last_read || 0, me).c });
  });
  items.sort((a, b) => (b.last ? b.last.created : 0) - (a.last ? a.last.created : 0));
  res.json(items);
});
app.post('/api/group/:id/read', auth, (req, res) => {
  const g = +req.params.id;
  if (!inGroup(g, req.uid)) return res.status(403).json({ error: 'ممنوع' });
  const m = q('SELECT MAX(id) mx FROM gmsgs WHERE group_id=?').get(g).mx || 0;
  q('UPDATE group_members SET last_read=? WHERE group_id=? AND user_id=?').run(m, g, req.uid);
  res.json({ ok: true });
});

// ---------- Group management ----------
app.get('/api/groups/:id', auth, (req, res) => {
  const g = q('SELECT * FROM groups_ WHERE id=?').get(+req.params.id);
  if (!g) return res.status(404).json({ error: 'ما كاينش' });
  const member = inGroup(g.id, req.uid);
  if (!member && !g.public) return res.status(403).json({ error: 'ممنوع' });
  const ms = q('SELECT u.* FROM group_members m JOIN users u ON u.id=m.user_id WHERE m.group_id=?').all(g.id);
  res.json({ id: g.id, name: g.name, description: g.description || '', public: !!g.public, owner: g.owner, is_member: member, count: ms.length, members: member ? ms.map((u) => ({ ...pub(u), online: isOnline(u.id) })) : [] });
});
app.post('/api/groups/:id/join', auth, (req, res) => {
  const g = q('SELECT * FROM groups_ WHERE id=?').get(+req.params.id);
  if (!g || !g.public) return res.status(403).json({ error: 'ممنوع' });
  if (!inGroup(g.id, req.uid)) { q('INSERT INTO group_members(group_id,user_id) VALUES(?,?)').run(g.id, req.uid); notify(g.owner, 'group_join', req.uid, g.id); }
  res.json({ ok: true });
});
app.post('/api/groups/:id/leave', auth, (req, res) => {
  const g = q('SELECT * FROM groups_ WHERE id=?').get(+req.params.id);
  if (!g || !inGroup(g.id, req.uid)) return res.json({ ok: true });
  q('DELETE FROM group_members WHERE group_id=? AND user_id=?').run(g.id, req.uid);
  const rest = q('SELECT user_id FROM group_members WHERE group_id=? ORDER BY rowid').all(g.id);
  if (!rest.length) { q('DELETE FROM groups_ WHERE id=?').run(g.id); q('DELETE FROM gmsgs WHERE group_id=?').run(g.id); }
  else if (g.owner === req.uid) q('UPDATE groups_ SET owner=? WHERE id=?').run(rest[0].user_id, g.id);
  res.json({ ok: true });
});
app.post('/api/groups/:id/members', auth, (req, res) => {
  const gid = +req.params.id;
  if (!inGroup(gid, req.uid)) return res.status(403).json({ error: 'ممنوع' });
  const fr = new Set(friendIds(req.uid));
  (req.body.ids || []).map(Number).filter((i) => fr.has(i) && !inGroup(gid, i)).forEach((i) => { q('INSERT INTO group_members(group_id,user_id) VALUES(?,?)').run(gid, i); notify(i, 'group_add', req.uid, gid); });
  res.json({ ok: true });
});
app.put('/api/groups/:id', auth, (req, res) => {
  const g = q('SELECT * FROM groups_ WHERE id=?').get(+req.params.id);
  if (!g || g.owner !== req.uid) return res.status(403).json({ error: 'ممنوع' });
  q('UPDATE groups_ SET name=?, description=?, public=? WHERE id=?').run(clean(req.body.name, 60) || g.name, clean(req.body.description, 300), req.body.public ? 1 : 0, g.id);
  res.json({ ok: true });
});

// ---------- Pages ----------
const pageRow = (p, uid) => ({ id: p.id, name: p.name, about: p.about || '', avatar: p.avatar || null, owner: p.owner, is_owner: p.owner === uid, followers: q('SELECT COUNT(*) c FROM page_follows WHERE page_id=?').get(p.id).c, following: !!q('SELECT 1 FROM page_follows WHERE page_id=? AND user_id=?').get(p.id, uid) });
app.post('/api/pages', auth, limit('pg',5,3600000), (req, res) => {
  const name = clean(req.body.name, 60);
  if (name.length < 2) return res.status(400).json({ error: 'سمية الصفحة قصيرة' });
  if (q('SELECT COUNT(*) c FROM pages WHERE owner=?').get(req.uid).c >= 5) return res.status(400).json({ error: 'الحد الأقصى 5 صفحات' });
  const r = q('INSERT INTO pages(owner,name,about,avatar,created) VALUES(?,?,?,?,?)').run(req.uid, name, clean(req.body.about, 400), imgOk(req.body.avatar), now());
  res.json({ id: Number(r.lastInsertRowid) });
});
app.get('/api/my/pages', auth, (req, res) => { res.json(q('SELECT * FROM pages WHERE owner=? ORDER BY id').all(req.uid).map((p) => pageRow(p, req.uid))); });
app.get('/api/pages/:id', auth, (req, res) => {
  const p = q('SELECT * FROM pages WHERE id=?').get(+req.params.id);
  if (!p) return res.status(404).json({ error: 'ما كاينش' });
  res.json({ ...pageRow(p, req.uid), posts: q('SELECT * FROM posts WHERE page_id=? ORDER BY id DESC LIMIT 30').all(p.id).map((x) => postRow(x, req.uid)) });
});
app.put('/api/pages/:id', auth, (req, res) => {
  const p = q('SELECT * FROM pages WHERE id=?').get(+req.params.id);
  if (!p || p.owner !== req.uid) return res.status(403).json({ error: 'ممنوع' });
  const av = req.body.avatar === undefined ? p.avatar : imgOk(req.body.avatar);
  q('UPDATE pages SET name=?, about=?, avatar=? WHERE id=?').run(clean(req.body.name, 60) || p.name, clean(req.body.about, 400), av, p.id);
  res.json({ ok: true });
});
function dropPage(id) { q('SELECT id FROM posts WHERE page_id=?').all(id).forEach((x) => dropPost(x.id)); q('DELETE FROM page_follows WHERE page_id=?').run(id); q('DELETE FROM pages WHERE id=?').run(id); }
app.delete('/api/pages/:id', auth, (req, res) => {
  const p = q('SELECT * FROM pages WHERE id=?').get(+req.params.id);
  if (p && (p.owner === req.uid || req.uid === adminId())) dropPage(p.id);
  res.json({ ok: true });
});
app.post('/api/pages/:id/follow', auth, (req, res) => {
  const p = q('SELECT * FROM pages WHERE id=?').get(+req.params.id);
  if (!p) return res.status(404).json({ error: 'ما كاينش' });
  if (q('SELECT 1 FROM page_follows WHERE page_id=? AND user_id=?').get(p.id, req.uid)) q('DELETE FROM page_follows WHERE page_id=? AND user_id=?').run(p.id, req.uid);
  else { q('INSERT INTO page_follows VALUES(?,?)').run(p.id, req.uid); notify(p.owner, 'page_follow', req.uid, p.id); }
  res.json({ ok: true });
});
app.get('/api/explore', auth, (req, res) => {
  const pages = q('SELECT p.*, (SELECT COUNT(*) FROM page_follows f WHERE f.page_id=p.id) fc FROM pages p ORDER BY fc DESC, p.id DESC LIMIT 20').all().map((p) => pageRow(p, req.uid));
  const groups = q('SELECT g.*, (SELECT COUNT(*) FROM group_members m WHERE m.group_id=g.id) mc FROM groups_ g WHERE g.public=1 ORDER BY mc DESC, g.id DESC LIMIT 20').all()
    .map((g) => ({ id: g.id, name: g.name, description: g.description || '', count: g.mc, joined: inGroup(g.id, req.uid) }));
  res.json({ pages, groups });
});

// ---------- Search ----------
app.get('/api/search', auth, (req, res) => {
  const t = clean(req.query.q, 40);
  if (t.length < 2) return res.json({ people: [], posts: [], pages: [], groups: [] });
  const s = likeEsc(t), ids = [req.uid, ...friendIds(req.uid)];
  res.json({
    people: q('SELECT * FROM users WHERE (username LIKE ? OR name LIKE ?) AND id!=? LIMIT 15').all(s, s, req.uid).filter((u) => !blocked(req.uid, u.id)).map((u) => ({ ...pub(u), friendship: friendStatus(req.uid, u.id) })),
    posts: q(`SELECT * FROM posts WHERE text LIKE ? AND ((page_id IS NULL AND user_id IN (${ids.map(() => '?').join(',')})) OR page_id IS NOT NULL) ORDER BY id DESC LIMIT 20`).all(s, ...ids).map((p) => postRow(p, req.uid)),
    pages: q('SELECT * FROM pages WHERE name LIKE ? LIMIT 10').all(s).map((p) => pageRow(p, req.uid)),
    groups: q('SELECT g.*, (SELECT COUNT(*) FROM group_members m WHERE m.group_id=g.id) mc FROM groups_ g WHERE g.public=1 AND g.name LIKE ? LIMIT 10').all(s).map((g) => ({ id: g.id, name: g.name, description: g.description || '', count: g.mc, joined: inGroup(g.id, req.uid) })),
  });
});

// ---------- Block / Report / Admin ----------
app.post('/api/block', auth, (req, res) => {
  const o = +req.body.id;
  if (!o || o === req.uid) return res.status(400).json({ error: 'خطأ' });
  if (req.body.blocked) { q('INSERT OR IGNORE INTO blocks VALUES(?,?)').run(req.uid, o); q('DELETE FROM friends WHERE (a=? AND b=?) OR (a=? AND b=?)').run(req.uid, o, o, req.uid); }
  else q('DELETE FROM blocks WHERE user_id=? AND blocked_id=?').run(req.uid, o);
  res.json({ ok: true });
});
app.post('/api/report', auth, limit('rp',20,3600000), (req, res) => {
  const type = req.body.type, ref = +req.body.id;
  const target = { post: 'posts', comment: 'comments', user: 'users', page: 'pages', listing: 'listings', event: 'events' }[type];
  if (!target || !q(`SELECT 1 FROM ${target} WHERE id=?`).get(ref)) return res.status(400).json({ error: 'خطأ' });
  if (!q("SELECT 1 FROM reports WHERE reporter=? AND type=? AND ref=? AND status='open'").get(req.uid, type, ref)) {
    q('INSERT INTO reports(reporter,type,ref,reason,created) VALUES(?,?,?,?,?)').run(req.uid, type, ref, clean(req.body.reason, 300), now());
    notify(adminId(), 'report', req.uid, ref);
  }
  res.json({ ok: true });
});
const isAdminReq = (req, res) => { if (req.uid !== adminId()) { res.status(403).json({ error: 'ممنوع' }); return false; } return true; };
app.get('/api/admin/reports', auth, (req, res) => {
  if (!isAdminReq(req, res)) return;
  res.json(q("SELECT * FROM reports WHERE status='open' ORDER BY id DESC LIMIT 50").all().map((r) => {
    let target = null;
    if (r.type === 'post') { const p = q('SELECT * FROM posts WHERE id=?').get(r.ref); target = p ? { text: p.text, image: postImages(p)[0] || null, author: pub(q('SELECT * FROM users WHERE id=?').get(p.user_id)) } : null; }
    if (r.type === 'comment') { const c = q('SELECT * FROM comments WHERE id=?').get(r.ref); target = c ? { text: c.text, author: pub(q('SELECT * FROM users WHERE id=?').get(c.user_id)) } : null; }
    if (r.type === 'user') target = { author: pub(q('SELECT * FROM users WHERE id=?').get(r.ref)) };
    if (r.type === 'listing') { const l = q('SELECT * FROM listings WHERE id=?').get(r.ref); target = l ? { text: l.title + ' · ' + l.price, author: pub(q('SELECT * FROM users WHERE id=?').get(l.user_id)) } : null; }
    if (r.type === 'event') { const l = q('SELECT * FROM events WHERE id=?').get(r.ref); target = l ? { text: l.title, author: pub(q('SELECT * FROM users WHERE id=?').get(l.user_id)) } : null; }
    if (r.type === 'page') { const p = q('SELECT * FROM pages WHERE id=?').get(r.ref); target = p ? { text: p.name, author: pub(q('SELECT * FROM users WHERE id=?').get(p.owner)) } : null; }
    return { id: r.id, type: r.type, ref: r.ref, reason: r.reason, created: r.created, reporter: pub(q('SELECT * FROM users WHERE id=?').get(r.reporter)), target };
  }));
});
app.post('/api/admin/reports/:id', auth, (req, res) => {
  if (!isAdminReq(req, res)) return;
  const r = q('SELECT * FROM reports WHERE id=?').get(+req.params.id);
  if (!r) return res.status(404).json({ error: 'ما كاينش' });
  if (req.body.action === 'delete') {
    if (r.type === 'post') dropPost(r.ref);
    if (r.type === 'comment') q('DELETE FROM comments WHERE id=?').run(r.ref);
    if (r.type === 'page') dropPage(r.ref);
    if (r.type === 'listing') q('DELETE FROM listings WHERE id=?').run(r.ref);
    if (r.type === 'event') { q('DELETE FROM events WHERE id=?').run(r.ref); q('DELETE FROM event_going WHERE event_id=?').run(r.ref); }
  }
  q('UPDATE reports SET status=? WHERE id=?').run(req.body.action === 'delete' ? 'actioned' : 'dismissed', r.id);
  res.json({ ok: true });
});

// ---------- Sockets ----------
io.use((socket, next) => {
  const s = q('SELECT user_id FROM sessions WHERE token=?').get(socket.handshake.auth.token || '');
  if (!s) return next(new Error('auth'));
  const bu = q('SELECT banned FROM users WHERE id=?').get(s.user_id);
  if (!bu || bu.banned) return next(new Error('auth'));
  socket.uid = s.user_id;
  next();
});
io.on('connection', (socket) => {
  const uid = socket.uid;
  socket.join('u' + uid);
  online.set(uid, (online.get(uid) || 0) + 1);
  friendIds(uid).forEach((f) => emitTo(f, 'presence', { id: uid, online: true }));
  socket.on('dm', ({ to, text, image, audio }) => {
    if (!rl('dm' + uid, 40, 60000)) return;
    text = clean(text, 2000); to = +to; image = imgOk(image); audio = audOk(audio);
    if ((!text && !image && !audio) || !canDm(uid, to)) return;
    const r = q('INSERT INTO dms(from_id,to_id,text,image,audio,created) VALUES(?,?,?,?,?,?)').run(uid, to, text, image, audio, now());
    const m = { ...q('SELECT * FROM dms WHERE id=?').get(r.lastInsertRowid), reactions: [] };
    emitTo(to, 'dm', m); emitTo(uid, 'dm', m);
    if (!isOnline(to)) { const f = q('SELECT name FROM users WHERE id=?').get(uid); pushUser(to, { title: f.name, body: text || (audio ? 'رسالة صوتية' : 'صورة'), tag: 'dm' + uid }); }
  });
  socket.on('gmsg', ({ group, text, image, audio }) => {
    if (!rl('gm' + uid, 40, 60000)) return;
    text = clean(text, 2000); group = +group; image = imgOk(image); audio = audOk(audio);
    if ((!text && !image && !audio) || !inGroup(group, uid)) return;
    const r = q('INSERT INTO gmsgs(group_id,from_id,text,image,audio,created) VALUES(?,?,?,?,?,?)').run(group, uid, text, image, audio, now());
    const m = { ...q('SELECT m.*, u.name, (u.verified=1 OR u.is_admin=1) AS fv FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE m.id=?').get(r.lastInsertRowid), reactions: [] };
    const gname = (q('SELECT name FROM groups_ WHERE id=?').get(group) || {}).name || 'ZChat';
    q('SELECT user_id FROM group_members WHERE group_id=?').all(group).forEach((x) => { emitTo(x.user_id, 'gmsg', m); if (x.user_id !== uid) pushUser(x.user_id, { title: gname, body: (m.name ? m.name + ': ' : '') + (text || (audio ? 'رسالة صوتية' : 'صورة')), tag: 'g' + group }); });
  });
  // WebRTC calls: the server only relays signaling between two users
  socket.on('call', (d) => {
    if (!d || typeof d !== 'object') return;
    const to = +d.to, t = d.type;
    if (!['offer', 'answer', 'ice', 'end', 'reject', 'busy'].includes(t) || !canDm(uid, to)) return;
    if (t === 'offer') {
      if (!rl('co' + uid, 15, 60000)) return;
      if (!isOnline(to)) return emitTo(uid, 'call', { from: to, type: 'end', reason: 'offline' });
      const me = q('SELECT * FROM users WHERE id=?').get(uid); d.caller = pub(me);
    }
    const out = { from: uid, type: t, video: !!d.video, caller: d.caller, sdp: typeof d.sdp === 'object' ? { type: String(d.sdp.type).slice(0, 12), sdp: String(d.sdp.sdp || '').slice(0, 30000) } : undefined,
      candidate: d.candidate && typeof d.candidate === 'object' ? { candidate: String(d.candidate.candidate || '').slice(0, 600), sdpMid: d.candidate.sdpMid == null ? null : String(d.candidate.sdpMid).slice(0, 20), sdpMLineIndex: Number.isInteger(d.candidate.sdpMLineIndex) ? d.candidate.sdpMLineIndex : null } : undefined };
    emitTo(to, 'call', out);
  });
  socket.on('typing', ({ to }) => emitTo(+to, 'typing', { from: uid }));
  socket.on('read', ({ from }) => { // I opened the chat with `from`: mark their messages to me as read
    from = +from;
    const r = q('UPDATE dms SET read=1 WHERE from_id=? AND to_id=? AND read=0').run(from, uid);
    if (r.changes) emitTo(from, 'read', { by: uid });
  });
  socket.on('react', ({ kind, id, emoji }) => {
    id = +id;
    if (!['d', 'g'].includes(kind) || (emoji && !EMOJIS.includes(emoji))) return;
    let targets = [];
    if (kind === 'd') {
      const m = q('SELECT from_id, to_id FROM dms WHERE id=?').get(id);
      if (!m || (m.from_id !== uid && m.to_id !== uid)) return;
      targets = [m.from_id, m.to_id];
    } else {
      const m = q('SELECT group_id FROM gmsgs WHERE id=?').get(id);
      if (!m || !inGroup(m.group_id, uid)) return;
      targets = q('SELECT user_id FROM group_members WHERE group_id=?').all(m.group_id).map((x) => x.user_id);
    }
    const cur = q('SELECT emoji FROM msg_react WHERE kind=? AND msg_id=? AND user_id=?').get(kind, id, uid);
    if (!emoji || (cur && cur.emoji === emoji)) { q('DELETE FROM msg_react WHERE kind=? AND msg_id=? AND user_id=?').run(kind, id, uid); emoji = null; }
    else q('INSERT OR REPLACE INTO msg_react VALUES(?,?,?,?)').run(kind, id, uid, emoji);
    targets.forEach((t) => emitTo(t, 'react', { kind, id, user_id: uid, emoji }));
  });
  socket.on('disconnect', () => {
    online.set(uid, (online.get(uid) || 1) - 1);
    if (!isOnline(uid)) { q('UPDATE users SET last_seen=? WHERE id=?').run(now(), uid); friendIds(uid).forEach((f) => emitTo(f, 'presence', { id: uid, online: false })); }
  });
});

app.get('/health', (req, res) => res.send('ok'));
process.on('uncaughtException', (e) => console.error('uncaught', e));
process.on('unhandledRejection', (e) => console.error('unhandled', e));
async function shutdown() { try { await Promise.race([flush(), new Promise((r) => setTimeout(r, 4000))]); } catch (e) {} process.exit(0); }
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
(async () => {
  if (REMOTE) {
    for (let i = 1; ; i++) {
      try { await restoreFromRemote(); break; } catch (e) { console.error('restore failed (' + i + '/5):', e.message); if (i >= 5) { console.error('Cannot reach Turso. Check TURSO_URL and TURSO_TOKEN.'); process.exit(1); } await new Promise((r) => setTimeout(r, 3000)); }
    }
    console.log('persistence: Turso ON');
  } else console.log('persistence: OFF (data is lost on restart). Set TURSO_URL and TURSO_TOKEN to enable.');
  console.log(ADMIN_KEY.length >= 8 ? 'admin: claim with ADMIN_SETUP_KEY (set)' : 'admin: DISABLED (set ADMIN_SETUP_KEY with 8+ characters to enable the admin role)');
  server.listen(PORT, '0.0.0.0', () => console.log('ZChat running on port ' + PORT));
})();
