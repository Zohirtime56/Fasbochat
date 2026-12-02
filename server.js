const express = require('express');
const http = require('http');
const crypto = require('crypto');
const path = require('path');
const { Server } = require('socket.io');
const { DatabaseSync } = require('node:sqlite'); // Node 22.5+, no native build needed

const PORT = process.env.PORT || 3000;
const ADMIN = (process.env.ADMIN_USERNAME || 'zouhir').toLowerCase();
const DB_FILE = process.env.DB_PATH || path.join(__dirname, 'data.db');
const db = new DatabaseSync(DB_FILE);
try { db.exec('PRAGMA journal_mode = WAL'); } catch (e) {}
db.exec(`
CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY, username TEXT UNIQUE, name TEXT, pass TEXT, salt TEXT, bio TEXT DEFAULT '', created INTEGER);
CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY, user_id INTEGER);
CREATE TABLE IF NOT EXISTS friends(a INTEGER, b INTEGER, status TEXT, PRIMARY KEY(a,b));
CREATE TABLE IF NOT EXISTS posts(id INTEGER PRIMARY KEY, user_id INTEGER, text TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS likes(post_id INTEGER, user_id INTEGER, PRIMARY KEY(post_id,user_id));
CREATE TABLE IF NOT EXISTS comments(id INTEGER PRIMARY KEY, post_id INTEGER, user_id INTEGER, text TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS dms(id INTEGER PRIMARY KEY, from_id INTEGER, to_id INTEGER, text TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS groups_(id INTEGER PRIMARY KEY, name TEXT, owner INTEGER);
CREATE TABLE IF NOT EXISTS group_members(group_id INTEGER, user_id INTEGER, PRIMARY KEY(group_id,user_id));
CREATE TABLE IF NOT EXISTS gmsgs(id INTEGER PRIMARY KEY, group_id INTEGER, from_id INTEGER, text TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS images(id TEXT PRIMARY KEY, user_id INTEGER, mime TEXT, data BLOB, created INTEGER);
CREATE TABLE IF NOT EXISTS post_react(post_id INTEGER, user_id INTEGER, emoji TEXT, PRIMARY KEY(post_id,user_id));
CREATE TABLE IF NOT EXISTS msg_react(kind TEXT, msg_id INTEGER, user_id INTEGER, emoji TEXT, PRIMARY KEY(kind,msg_id,user_id));
CREATE TABLE IF NOT EXISTS stories(id INTEGER PRIMARY KEY, user_id INTEGER, image TEXT, text TEXT, bg TEXT, created INTEGER);
CREATE TABLE IF NOT EXISTS story_views(story_id INTEGER, user_id INTEGER, created INTEGER, PRIMARY KEY(story_id,user_id));
CREATE TABLE IF NOT EXISTS notifs(id INTEGER PRIMARY KEY, user_id INTEGER, type TEXT, from_id INTEGER, ref INTEGER, created INTEGER, read INTEGER DEFAULT 0);
`);
for (const sql of [
  'ALTER TABLE users ADD COLUMN avatar TEXT',
  'ALTER TABLE posts ADD COLUMN image TEXT',
  'ALTER TABLE dms ADD COLUMN image TEXT',
  'ALTER TABLE dms ADD COLUMN read INTEGER DEFAULT 0',
  'ALTER TABLE gmsgs ADD COLUMN image TEXT',
  'ALTER TABLE users ADD COLUMN verified INTEGER DEFAULT 0',
]) { try { db.exec(sql); } catch (e) { /* column exists */ } }

const q = (s) => db.prepare(s);
const hash = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const now = () => Date.now();
const clean = (s, n = 2000) => String(s || '').trim().slice(0, n);
const isAdminU = (u) => !!u && u.username === ADMIN;
const pub = (u) => u && { id: u.id, username: u.username, name: u.name, bio: u.bio, avatar: u.avatar || null, verified: !!u.verified || isAdminU(u) };
const EMOJIS = ['👍', '❤️', '😂', '😮', '😢', '🔥'];
const DAY = 86400000;
const IMG_LIMIT = 700 * 1024, IMG_PER_USER = 300;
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
  if (to === from) return;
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
  const posts = q('SELECT * FROM posts WHERE user_id=? ORDER BY id DESC LIMIT 30').all(u.id).map((p) => postRow(p, req.uid));
  res.json({ ...pub(u), online: isOnline(u.id), friendship: friendStatus(req.uid, u.id), friends: friendIds(u.id).length, posts });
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
  const get = (ids) => ids.map((id) => ({ ...pub(q('SELECT * FROM users WHERE id=?').get(id)), online: isOnline(id) }));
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
function postRow(p, uid) {
  const r = reactSummary(p.id, uid);
  return {
    id: p.id, user_id: p.user_id, text: p.text, image: p.image || null, created: p.created,
    author: pub(q('SELECT * FROM users WHERE id=?').get(p.user_id)),
    reactions: r.list, likes: r.total, mine: r.mine, liked: !!r.mine,
    comments: q('SELECT c.*, u.name, u.avatar, u.username, (u.verified=1 OR u.username=?) AS verified FROM comments c JOIN users u ON u.id=c.user_id WHERE post_id=? ORDER BY c.id').all(ADMIN, p.id).map((c) => ({ ...c, verified: !!c.verified })),
  };
}
app.get('/api/feed', auth, (req, res) => {
  const ids = [req.uid, ...friendIds(req.uid)];
  const rows = q(`SELECT * FROM posts WHERE user_id IN (${ids.map(() => '?').join(',')}) ORDER BY id DESC LIMIT 50`).all(...ids);
  res.json(rows.map((p) => postRow(p, req.uid)));
});
app.post('/api/posts', auth, (req, res) => {
  const text = clean(req.body.text);
  const image = imgOk(req.body.image);
  if (!text && !image) return res.status(400).json({ error: 'فارغ' });
  q('INSERT INTO posts(user_id,text,image,created) VALUES(?,?,?,?)').run(req.uid, text, image, now());
  res.json({ ok: true });
});
app.delete('/api/posts/:id', auth, (req, res) => { q('DELETE FROM posts WHERE id=? AND user_id=?').run(+req.params.id, req.uid); res.json({ ok: true }); });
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
  const g = q('INSERT INTO groups_(name,owner) VALUES(?,?)').run(name, req.uid);
  members.forEach((m) => q('INSERT INTO group_members VALUES(?,?)').run(g.lastInsertRowid, m));
  res.json({ id: Number(g.lastInsertRowid) });
});
const inGroup = (g, u) => !!q('SELECT 1 FROM group_members WHERE group_id=? AND user_id=?').get(g, u);
app.get('/api/group/:id', auth, (req, res) => {
  const g = +req.params.id;
  if (!inGroup(g, req.uid)) return res.status(403).json({ error: 'ممنوع' });
  const rows = q('SELECT m.*, u.name, (u.verified=1 OR u.username=?) AS fv FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE group_id=? ORDER BY m.id DESC LIMIT 100').all(ADMIN, g).reverse();
  res.json(withReacts('g', rows));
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
    if ((!text && !image) || friendStatus(uid, to) !== 'friends') return;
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
    if (!isOnline(uid)) friendIds(uid).forEach((f) => emitTo(f, 'presence', { id: uid, online: false }));
  });
});

app.get('/health', (req, res) => res.send('ok'));
process.on('uncaughtException', (e) => console.error('uncaught', e));
server.listen(PORT, '0.0.0.0', () => console.log('ZChat running on port ' + PORT));
