const express = require('express');
const http = require('http');
const crypto = require('crypto');
const path = require('path');
const { Server } = require('socket.io');
const { DatabaseSync } = require('node:sqlite'); // Node 22.5+, no native build needed

const PORT = process.env.PORT || 3000;
const ADMIN = (process.env.ADMIN_USERNAME || 'zouhir').toLowerCase();
const DB_FILE = process.env.DB_PATH || path.join(__dirname, 'data.db');
const REMOTE_URL = (process.env.TURSO_URL || '').trim().replace(/^(libsql|turso|wss?):\/\//, 'https://').replace(/\/+$/, '');
const REMOTE_TOKEN = (process.env.TURSO_TOKEN || '').trim();
const REMOTE = !!(REMOTE_URL && REMOTE_TOKEN);
const fs = require('fs');
if (REMOTE) for (const f of [DB_FILE, DB_FILE + '-wal', DB_FILE + '-shm']) { try { fs.unlinkSync(f); } catch (e) {} } // rebuilt from Turso at boot
const db = new DatabaseSync(DB_FILE);
try { db.exec('PRAGMA journal_mode = WAL'); } catch (e) {}
const SCHEMA = [
`CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, username TEXT UNIQUE, name TEXT, pass TEXT, salt TEXT, bio TEXT DEFAULT '', created INTEGER, avatar TEXT, verified INTEGER DEFAULT 0, last_seen INTEGER DEFAULT 0)`,
`CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user_id INTEGER)`,
`CREATE TABLE IF NOT EXISTS friends(a INTEGER, b INTEGER, status TEXT, PRIMARY KEY(a,b))`,
`CREATE TABLE IF NOT EXISTS posts(id INTEGER PRIMARY KEY, user_id INTEGER, text TEXT, created INTEGER, image TEXT, images TEXT, video TEXT, edited INTEGER DEFAULT 0, page_id INTEGER)`,
`CREATE TABLE IF NOT EXISTS likes(post_id INTEGER, user_id INTEGER, PRIMARY KEY(post_id,user_id))`,
`CREATE TABLE IF NOT EXISTS comments(id INTEGER PRIMARY KEY, post_id INTEGER, user_id INTEGER, text TEXT, created INTEGER)`,
`CREATE TABLE IF NOT EXISTS dms(id INTEGER PRIMARY KEY, from_id INTEGER, to_id INTEGER, text TEXT, created INTEGER, image TEXT, read INTEGER DEFAULT 0)`,
`CREATE TABLE IF NOT EXISTS groups_(id INTEGER PRIMARY KEY, name TEXT, owner INTEGER, description TEXT DEFAULT '', public INTEGER DEFAULT 0, avatar TEXT)`,
`CREATE TABLE IF NOT EXISTS group_members(group_id INTEGER, user_id INTEGER, last_read INTEGER DEFAULT 0, PRIMARY KEY(group_id,user_id))`,
`CREATE TABLE IF NOT EXISTS gmsgs(id INTEGER PRIMARY KEY, group_id INTEGER, from_id INTEGER, text TEXT, created INTEGER, image TEXT)`,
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
];
const TABLES = ['users', 'sessions', 'friends', 'posts', 'likes', 'comments', 'dms', 'groups_', 'group_members', 'gmsgs', 'images', 'videos', 'post_react', 'msg_react', 'stories', 'story_views', 'notifs', 'pages', 'page_follows', 'reports', 'blocks'];
const MIGRATE = [ // older local files from earlier versions
  'ALTER TABLE users ADD COLUMN avatar TEXT', 'ALTER TABLE users ADD COLUMN verified INTEGER DEFAULT 0', 'ALTER TABLE users ADD COLUMN last_seen INTEGER DEFAULT 0',
  'ALTER TABLE posts ADD COLUMN image TEXT', 'ALTER TABLE posts ADD COLUMN images TEXT', 'ALTER TABLE posts ADD COLUMN video TEXT', 'ALTER TABLE posts ADD COLUMN edited INTEGER DEFAULT 0', 'ALTER TABLE posts ADD COLUMN page_id INTEGER',
  'ALTER TABLE dms ADD COLUMN image TEXT', 'ALTER TABLE dms ADD COLUMN read INTEGER DEFAULT 0', 'ALTER TABLE gmsgs ADD COLUMN image TEXT',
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
    const page = ['images', 'videos'].includes(t) ? 5 : 1500;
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
const isAdminU = (u) => !!u && u.username === ADMIN;
const pub = (u) => u && { id: u.id, username: u.username, name: u.name, bio: u.bio, avatar: u.avatar || null, verified: !!u.verified || isAdminU(u) };
const EMOJIS = ['👍', '❤️', '😂', '😮', '😢', '🔥'];
const DAY = 86400000;
const IMG_LIMIT = 700 * 1024, IMG_PER_USER = 300, VID_LIMIT = 6 * 1024 * 1024, VID_PER_USER = 20;
const adminId = () => { const a = q('SELECT id FROM users WHERE username=?').get(ADMIN); return a ? a.id : 0; };
const blocked = (a, b) => !!q('SELECT 1 FROM blocks WHERE (user_id=? AND blocked_id=?) OR (user_id=? AND blocked_id=?)').get(a, b, b, a);
const canDm = (a, b) => a !== b && !!q('SELECT 1 FROM users WHERE id=?').get(b) && !blocked(a, b);
const likeEsc = (t) => '%' + t.replace(/[%_\\]/g, '') + '%';
const vidOk = (id) => (id && /^[a-f0-9]{24}$/.test(id) && q('SELECT 1 FROM videos WHERE id=?').get(id)) ? id : null;
const imgOk = (id) => (id && /^[a-f0-9]{24}$/.test(id) && q('SELECT 1 FROM images WHERE id=?').get(id)) ? id : null;

const app = express();
const server = http.createServer(app);
const io = new Server(server);
app.disable('x-powered-by');
app.use((req, res, next) => { res.set('X-Content-Type-Options', 'nosniff'); next(); });
app.use(express.json({ limit: '100kb' }));
app.use(express.static(path.join(__dirname, 'public')));

const online = new Map();
const isOnline = (id) => (online.get(id) || 0) > 0;
function emitTo(uid, ev, data) { io.to('u' + uid).emit(ev, data); }

function auth(req, res, next) {
  const t = (req.headers.authorization || '').replace('Bearer ', '');
  const s = q('SELECT user_id FROM sessions WHERE token=?').get(t);
  if (!s) return res.status(401).json({ error: 'غير مسجل' });
  req.uid = s.user_id;
  next();
}
const newSession = (uid) => { const token = crypto.randomBytes(24).toString('hex'); q('INSERT INTO sessions VALUES(?,?)').run(token, uid); return token; };
function notify(to, type, from, ref = 0) {
  if (!to || to === from) return;
  q('INSERT INTO notifs(user_id,type,from_id,ref,created) VALUES(?,?,?,?,?)').run(to, type, from, ref, now());
  emitTo(to, 'notify', { type });
}

// ---------- Accounts ----------
const attempts = new Map();
app.post('/api/signup', (req, res) => {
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
  if (!u || hash(String(req.body.password || ''), u.salt) !== u.pass) { a.n++; attempts.set(key, a); return res.status(400).json({ error: 'معلومات غلط' }); }
  res.json({ token: newSession(u.id) });
});
app.post('/api/logout', auth, (req, res) => { q('DELETE FROM sessions WHERE token=?').run((req.headers.authorization || '').replace('Bearer ', '')); res.json({ ok: true }); });
app.get('/api/me', auth, (req, res) => { const u = q('SELECT * FROM users WHERE id=?').get(req.uid); res.json({ ...pub(u), is_admin: isAdminU(u) }); });
app.post('/api/admin/verify', auth, (req, res) => {
  const me = q('SELECT * FROM users WHERE id=?').get(req.uid);
  if (!isAdminU(me)) return res.status(403).json({ error: 'ممنوع' });
  const t = q('SELECT * FROM users WHERE id=?').get(+req.body.id);
  if (!t) return res.status(404).json({ error: 'ما كاينش' });
  q('UPDATE users SET verified=? WHERE id=?').run(req.body.verified ? 1 : 0, t.id);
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
  res.json({ ...pub(u), online: isOnline(u.id), last_seen: u.last_seen || 0, friendship: friendStatus(req.uid, u.id), friends: friendIds(u.id).length, blocked: !!q('SELECT 1 FROM blocks WHERE user_id=? AND blocked_id=?').get(req.uid, u.id), posts });
});

// ---------- Images ----------
app.post('/api/upload', auth, express.raw({ type: ['image/jpeg', 'image/png', 'image/webp'], limit: IMG_LIMIT }), (req, res) => {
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
app.post('/api/friends/request', auth, (req, res) => {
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
    reactions: r.list, likes: r.total, mine: r.mine, liked: !!r.mine,
    comments: q('SELECT c.*, u.name, u.avatar, u.username, (u.verified=1 OR u.username=?) AS verified FROM comments c JOIN users u ON u.id=c.user_id WHERE post_id=? ORDER BY c.id').all(ADMIN, p.id).map((c) => ({ ...c, verified: !!c.verified })),
  };
}
app.get('/api/feed', auth, (req, res) => {
  const ids = [req.uid, ...friendIds(req.uid)];
  const before = +req.query.before || 9e15;
  const rows = q(`SELECT * FROM posts WHERE id<? AND ((page_id IS NULL AND user_id IN (${ids.map(() => '?').join(',')})) OR page_id IN (SELECT page_id FROM page_follows WHERE user_id=?) OR page_id IN (SELECT id FROM pages WHERE owner=?)) ORDER BY id DESC LIMIT 30`).all(before, ...ids, req.uid, req.uid);
  res.json(rows.map((p) => postRow(p, req.uid)));
});
app.post('/api/posts', auth, (req, res) => {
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
  q('INSERT INTO posts(user_id,text,image,images,video,page_id,created) VALUES(?,?,?,?,?,?,?)').run(req.uid, text, imgs[0] || null, JSON.stringify(imgs), video, pageId, now());
  res.json({ ok: true });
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
app.post('/api/posts/:id/comments', auth, (req, res) => {
  const text = clean(req.body.text, 500);
  const p = q('SELECT user_id FROM posts WHERE id=?').get(+req.params.id);
  if (!text || !p) return res.status(400).json({ error: 'فارغ' });
  q('INSERT INTO comments(post_id,user_id,text,created) VALUES(?,?,?,?)').run(+req.params.id, req.uid, text, now());
  notify(p.user_id, 'comment', req.uid, +req.params.id);
  res.json({ ok: true });
});

// ---------- Stories (24h) ----------
app.post('/api/stories', auth, (req, res) => {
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
app.post('/api/groups', auth, (req, res) => {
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
  const rows = q('SELECT m.*, u.name, (u.verified=1 OR u.username=?) AS fv FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE group_id=? ORDER BY m.id DESC LIMIT 100').all(ADMIN, g).reverse();
  res.json(withReacts('g', rows));
});

// ---------- Videos ----------
app.post('/api/upload-video', auth, express.raw({ type: ['video/mp4', 'video/webm', 'video/quicktime'], limit: VID_LIMIT }), (req, res) => {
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
app.post('/api/pages', auth, (req, res) => {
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
app.post('/api/report', auth, (req, res) => {
  const type = req.body.type, ref = +req.body.id;
  const target = { post: 'posts', comment: 'comments', user: 'users', page: 'pages' }[type];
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
  }
  q('UPDATE reports SET status=? WHERE id=?').run(req.body.action === 'delete' ? 'actioned' : 'dismissed', r.id);
  res.json({ ok: true });
});

// ---------- Sockets ----------
io.use((socket, next) => {
  const s = q('SELECT user_id FROM sessions WHERE token=?').get(socket.handshake.auth.token || '');
  if (!s) return next(new Error('auth'));
  socket.uid = s.user_id;
  next();
});
io.on('connection', (socket) => {
  const uid = socket.uid;
  socket.join('u' + uid);
  online.set(uid, (online.get(uid) || 0) + 1);
  friendIds(uid).forEach((f) => emitTo(f, 'presence', { id: uid, online: true }));
  socket.on('dm', ({ to, text, image }) => {
    text = clean(text, 2000); to = +to; image = imgOk(image);
    if ((!text && !image) || !canDm(uid, to)) return;
    const r = q('INSERT INTO dms(from_id,to_id,text,image,created) VALUES(?,?,?,?,?)').run(uid, to, text, image, now());
    const m = { ...q('SELECT * FROM dms WHERE id=?').get(r.lastInsertRowid), reactions: [] };
    emitTo(to, 'dm', m); emitTo(uid, 'dm', m);
  });
  socket.on('gmsg', ({ group, text, image }) => {
    text = clean(text, 2000); group = +group; image = imgOk(image);
    if ((!text && !image) || !inGroup(group, uid)) return;
    const r = q('INSERT INTO gmsgs(group_id,from_id,text,image,created) VALUES(?,?,?,?,?)').run(group, uid, text, image, now());
    const m = { ...q('SELECT m.*, u.name, (u.verified=1 OR u.username=?) AS fv FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE m.id=?').get(ADMIN, r.lastInsertRowid), reactions: [] };
    q('SELECT user_id FROM group_members WHERE group_id=?').all(group).forEach((x) => emitTo(x.user_id, 'gmsg', m));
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
  server.listen(PORT, '0.0.0.0', () => console.log('ZChat running on port ' + PORT));
})();
