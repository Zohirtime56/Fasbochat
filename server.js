const express = require('express');
const http = require('http');
const crypto = require('crypto');
const path = require('path');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const DB_FILE = process.env.DB_PATH || path.join(__dirname, 'data.db');
const { DatabaseSync } = require('node:sqlite'); // Node 22.5+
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
`);
const q = (s) => db.prepare(s);
const hash = (p, salt) => crypto.scryptSync(p, salt, 32).toString('hex');
const now = () => Date.now();
const clean = (s, n = 2000) => String(s || '').trim().slice(0, n);
const pub = (u) => u && { id: u.id, username: u.username, name: u.name, bio: u.bio };

const app = express();
const server = http.createServer(app);
const io = new Server(server);
app.use(express.json({ limit: '100kb' }));
app.use(express.static(path.join(__dirname, 'public')));

const online = new Map(); // userId -> count
const isOnline = (id) => (online.get(id) || 0) > 0;

function auth(req, res, next) {
  const t = (req.headers.authorization || '').replace('Bearer ', '');
  const s = q('SELECT user_id FROM sessions WHERE token=?').get(t);
  if (!s) return res.status(401).json({ error: 'غير مسجل' });
  req.uid = s.user_id;
  next();
}
const newSession = (uid) => {
  const token = crypto.randomBytes(24).toString('hex');
  q('INSERT INTO sessions VALUES(?,?)').run(token, uid);
  return token;
};

// Accounts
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
app.post('/api/logout', auth, (req, res) => {
  q('DELETE FROM sessions WHERE token=?').run((req.headers.authorization || '').replace('Bearer ', ''));
  res.json({ ok: true });
});
app.get('/api/me', auth, (req, res) => res.json(pub(q('SELECT * FROM users WHERE id=?').get(req.uid))));
app.put('/api/me', auth, (req, res) => {
  q('UPDATE users SET name=?, bio=? WHERE id=?').run(clean(req.body.name, 60) || 'User', clean(req.body.bio, 300), req.uid);
  res.json({ ok: true });
});
app.get('/api/users', auth, (req, res) => {
  const s = '%' + clean(req.query.q, 30).replace(/[%_]/g, '') + '%';
  const rows = q('SELECT * FROM users WHERE (username LIKE ? OR name LIKE ?) AND id!=? LIMIT 20').all(s, s, req.uid);
  res.json(rows.map(pub));
});
app.get('/api/users/:id', auth, (req, res) => {
  const u = q('SELECT * FROM users WHERE id=?').get(+req.params.id);
  if (!u) return res.status(404).json({ error: 'ما كاينش' });
  const posts = q('SELECT p.*, (SELECT COUNT(*) FROM likes WHERE post_id=p.id) likes FROM posts p WHERE user_id=? ORDER BY id DESC LIMIT 30').all(u.id);
  res.json({ ...pub(u), online: isOnline(u.id), friendship: friendStatus(req.uid, u.id), posts });
});

// Friends
function friendStatus(me, other) {
  const f = q('SELECT * FROM friends WHERE (a=? AND b=?) OR (a=? AND b=?)').get(me, other, other, me);
  if (!f) return 'none';
  if (f.status === 'accepted') return 'friends';
  return f.a === me ? 'sent' : 'received';
}
const friendIds = (uid) => q("SELECT CASE WHEN a=? THEN b ELSE a END id FROM friends WHERE (a=? OR b=?) AND status='accepted'").all(uid, uid, uid).map((r) => r.id);
app.post('/api/friends/request', auth, (req, res) => {
  const o = +req.body.id;
  if (!o || o === req.uid || !q('SELECT 1 FROM users WHERE id=?').get(o)) return res.status(400).json({ error: 'خطأ' });
  const st = friendStatus(req.uid, o);
  if (st === 'received') { q("UPDATE friends SET status='accepted' WHERE a=? AND b=?").run(o, req.uid); }
  else if (st === 'none') { q("INSERT INTO friends VALUES(?,?,'pending')").run(req.uid, o); emitTo(o, 'notify', { type: 'friend_request' }); }
  res.json({ ok: true });
});
app.post('/api/friends/accept', auth, (req, res) => {
  q("UPDATE friends SET status='accepted' WHERE a=? AND b=?").run(+req.body.id, req.uid);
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

// Feed
const postRow = (p, uid) => ({
  ...p,
  author: pub(q('SELECT * FROM users WHERE id=?').get(p.user_id)),
  likes: q('SELECT COUNT(*) c FROM likes WHERE post_id=?').get(p.id).c,
  liked: !!q('SELECT 1 FROM likes WHERE post_id=? AND user_id=?').get(p.id, uid),
  comments: q('SELECT c.*, u.name FROM comments c JOIN users u ON u.id=c.user_id WHERE post_id=? ORDER BY c.id').all(p.id),
});
app.get('/api/feed', auth, (req, res) => {
  const ids = [req.uid, ...friendIds(req.uid)];
  const rows = q(`SELECT * FROM posts WHERE user_id IN (${ids.map(() => '?').join(',')}) ORDER BY id DESC LIMIT 50`).all(...ids);
  res.json(rows.map((p) => postRow(p, req.uid)));
});
app.post('/api/posts', auth, (req, res) => {
  const text = clean(req.body.text);
  if (!text) return res.status(400).json({ error: 'فارغ' });
  q('INSERT INTO posts(user_id,text,created) VALUES(?,?,?)').run(req.uid, text, now());
  res.json({ ok: true });
});
app.delete('/api/posts/:id', auth, (req, res) => {
  q('DELETE FROM posts WHERE id=? AND user_id=?').run(+req.params.id, req.uid);
  res.json({ ok: true });
});
app.post('/api/posts/:id/like', auth, (req, res) => {
  const id = +req.params.id;
  if (q('SELECT 1 FROM likes WHERE post_id=? AND user_id=?').get(id, req.uid)) q('DELETE FROM likes WHERE post_id=? AND user_id=?').run(id, req.uid);
  else q('INSERT INTO likes VALUES(?,?)').run(id, req.uid);
  res.json({ ok: true });
});
app.post('/api/posts/:id/comments', auth, (req, res) => {
  const text = clean(req.body.text, 500);
  if (!text) return res.status(400).json({ error: 'فارغ' });
  q('INSERT INTO comments(post_id,user_id,text,created) VALUES(?,?,?,?)').run(+req.params.id, req.uid, text, now());
  res.json({ ok: true });
});

// Chat
app.get('/api/dm/:id', auth, (req, res) => {
  const o = +req.params.id;
  res.json(q('SELECT * FROM dms WHERE (from_id=? AND to_id=?) OR (from_id=? AND to_id=?) ORDER BY id DESC LIMIT 100').all(req.uid, o, o, req.uid).reverse());
});
app.get('/api/groups', auth, (req, res) => {
  res.json(q('SELECT g.* FROM groups_ g JOIN group_members m ON m.group_id=g.id WHERE m.user_id=?').all(req.uid));
});
app.post('/api/groups', auth, (req, res) => {
  const name = clean(req.body.name, 60);
  if (!name) return res.status(400).json({ error: 'سمية المجموعة' });
  const allowed = new Set(friendIds(req.uid));
  const members = [...new Set([req.uid, ...(req.body.members || []).map(Number).filter((i) => allowed.has(i))])];
  const g = q('INSERT INTO groups_(name,owner) VALUES(?,?)').run(name, req.uid);
  members.forEach((m) => q('INSERT INTO group_members VALUES(?,?)').run(g.lastInsertRowid, m));
  res.json({ id: g.lastInsertRowid });
});
const inGroup = (g, u) => !!q('SELECT 1 FROM group_members WHERE group_id=? AND user_id=?').get(g, u);
app.get('/api/group/:id', auth, (req, res) => {
  const g = +req.params.id;
  if (!inGroup(g, req.uid)) return res.status(403).json({ error: 'ممنوع' });
  res.json(q('SELECT m.*, u.name FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE group_id=? ORDER BY m.id DESC LIMIT 100').all(g).reverse());
});

// Sockets
function emitTo(uid, ev, data) { io.to('u' + uid).emit(ev, data); }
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
  socket.on('dm', ({ to, text }) => {
    text = clean(text, 2000); to = +to;
    if (!text || friendStatus(uid, to) !== 'friends') return;
    const r = q('INSERT INTO dms(from_id,to_id,text,created) VALUES(?,?,?,?)').run(uid, to, text, now());
    const m = q('SELECT * FROM dms WHERE id=?').get(r.lastInsertRowid);
    emitTo(to, 'dm', m); emitTo(uid, 'dm', m);
  });
  socket.on('gmsg', ({ group, text }) => {
    text = clean(text, 2000); group = +group;
    if (!text || !inGroup(group, uid)) return;
    const r = q('INSERT INTO gmsgs(group_id,from_id,text,created) VALUES(?,?,?,?)').run(group, uid, text, now());
    const m = q('SELECT m.*, u.name FROM gmsgs m JOIN users u ON u.id=m.from_id WHERE m.id=?').get(r.lastInsertRowid);
    q('SELECT user_id FROM group_members WHERE group_id=?').all(group).forEach((x) => emitTo(x.user_id, 'gmsg', m));
  });
  socket.on('typing', ({ to }) => emitTo(+to, 'typing', { from: uid }));
  socket.on('disconnect', () => {
    online.set(uid, (online.get(uid) || 1) - 1);
    if (!isOnline(uid)) friendIds(uid).forEach((f) => emitTo(f, 'presence', { id: uid, online: false }));
  });
});

app.get('/health', (req, res) => res.send('ok'));
process.on('uncaughtException', (e) => console.error('uncaught', e));
server.listen(PORT, '0.0.0.0', () => console.log('ZChat running on port ' + PORT));
