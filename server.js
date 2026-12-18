/* 嗨现场 · 互动大屏服务端
 * 静态托管 + WebSocket 实时同步
 * 模块：弹幕祝福 / 手速竞速 / 金币雨 / 现场投票
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon'
};

const COLORS = ['#22e07c', '#5ea2ff', '#ffb35c', '#ff8fab', '#b58cff', '#4ad9c9', '#ff7b54', '#7bd44a', '#f5d34e', '#6ee7f9'];

const state = {
  mode: 'welcome',                 // welcome | danmaku | race | rain | vote
  players: new Map(),              // id -> {id,name,color,raceScore,coins,voted,lastSeen}
  race: { running: false, endAt: 0 },
  rain: { running: false, endAt: 0 },
  vote: { open: false, title: '', options: [], counts: [] },
  danmaku: []                      // 最近弹幕，供大屏后进补显
};

let nextId = 1;

/* ---------------- 工具 ---------------- */
function playerList() {
  return [...state.players.values()].map(p => ({ id: p.id, name: p.name, color: p.color }));
}
function rankList(key) {
  return [...state.players.values()]
    .map(p => ({ id: p.id, name: p.name, color: p.color, score: p[key] || 0 }))
    .sort((a, b) => b.score - a.score);
}
function modePayload() {
  return { t: 'mode', mode: state.mode, raceRunning: state.race.running, rainRunning: state.rain.running, voteOpen: state.vote.open };
}

const server = http.createServer((req, res) => {
  let url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/screen') url = '/screen.html';
  if (url === '/mobile') url = '/mobile.html';
  const file = path.join(PUBLIC, path.normalize(url).replace(/^(\.\.[\/\\])+/, ''));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end('Forbidden'); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('404 Not Found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, path: '/ws' });

function send(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function broadcast(obj, filter) {
  const s = JSON.stringify(obj);
  for (const c of wss.clients) { if (c.readyState === 1 && (!filter || filter(c))) c.send(s); }
}
const toScreens = o => broadcast(o, c => c.role === 'screen');
const toMobiles = o => broadcast(o, c => c.role === 'mobile');

/* ---------------- 流程控制 ---------------- */
function endRace() {
  if (!state.race.running) return;
  state.race.running = false;
  const list = rankList('raceScore');
  broadcast({ t: 'raceEnd', podium: list.slice(0, 3), list: list.slice(0, 20) });
  broadcast(modePayload());
}
function endRain() {
  if (!state.rain.running) return;
  state.rain.running = false;
  const list = rankList('coins');
  broadcast({ t: 'rainEnd', podium: list.slice(0, 3), list: list.slice(0, 10) });
  broadcast(modePayload());
}

// 每秒：竞速/金币雨计时与榜单推送
setInterval(() => {
  const now = Date.now();
  if (state.race.running && now >= state.race.endAt) endRace();
  if (state.rain.running && now >= state.rain.endAt) endRain();
  if (state.race.running) broadcast({ t: 'raceTick', list: rankList('raceScore').slice(0, 20), left: Math.max(0, Math.ceil((state.race.endAt - now) / 1000)) });
  if (state.rain.running) broadcast({ t: 'rainTick', list: rankList('coins').slice(0, 10) });
}, 1000);

// 掉线清理：90 秒无心跳移除
setInterval(() => {
  const now = Date.now(); let changed = false;
  for (const [id, p] of state.players) {
    if (now - p.lastSeen > 90000) { state.players.delete(id); changed = true; }
  }
  if (changed) broadcast({ t: 'players', n: state.players.size, list: playerList() });
}, 20000);

// 心跳
setInterval(() => {
  for (const c of wss.clients) {
    if (c.readyState !== 1) continue;
    if (!c.isAlive) { c.terminate(); continue; }
    c.isAlive = false;
    c.ping();
  }
}, 30000);

/* ---------------- 消息处理 ---------------- */
wss.on('connection', ws => {
  ws.role = null; ws.pid = null; ws.isAlive = true;
  ws.lastDm = 0; ws.lastRace = 0; ws.lastCoin = 0;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', buf => {
    let m; try { m = JSON.parse(buf.toString()); } catch { return; }
    try { handle(ws, m); } catch (e) { /* 单条消息异常不影响服务 */ }
  });
  ws.on('close', () => { /* 玩家由 90 秒清理统一处理 */ });
});

function handle(ws, m) {
  switch (m.t) {
    case 'hello': {
      ws.role = m.role === 'screen' ? 'screen' : 'mobile';
      if (ws.role === 'screen') {
        send(ws, {
          t: 'init', mode: state.mode, players: playerList(), n: state.players.size,
          danmaku: state.danmaku.slice(-20), vote: state.vote,
          race: state.race, rain: state.rain
        });
      } else {
        // 断线重连：尝试恢复身份
        if (m.resume && state.players.has(m.resume)) {
          ws.pid = m.resume;
          const p = state.players.get(ws.pid);
          p.lastSeen = Date.now();
          send(ws, { t: 'joined', id: p.id, name: p.name, color: p.color, resumed: true });
          if (state.vote.open) send(ws, { t: 'voteOpen', title: state.vote.title, options: state.vote.options });
        }
        send(ws, { t: 'init', mode: state.mode, raceRunning: state.race.running, rainRunning: state.rain.running, vote: state.vote });
      }
      break;
    }

    case 'join': {
      if (ws.role !== 'mobile') return;
      let name = String(m.name || '').replace(/[<>&"']/g, '').trim().slice(0, 8);
      if (!name) name = '玩家' + nextId;
      const id = 'p' + (nextId++);
      const color = COLORS[[...state.players.keys()].length % COLORS.length];
      state.players.set(id, { id, name, color, raceScore: 0, coins: 0, voted: null, lastSeen: Date.now() });
      ws.pid = id;
      send(ws, { t: 'joined', id, name, color });
      if (state.vote.open) send(ws, { t: 'voteOpen', title: state.vote.title, options: state.vote.options });
      broadcast({ t: 'players', n: state.players.size, list: playerList() }, c => c.role === 'screen');
      send(ws, modePayload());
      break;
    }

    case 'dm': {
      if (ws.role !== 'mobile' || !ws.pid) return;
      const now = Date.now();
      if (now - ws.lastDm < 1500) { send(ws, { t: 'dmSlow' }); return; }
      const text = String(m.text || '').replace(/[<>&"']/g, '').trim().slice(0, 30);
      if (!text) return;
      ws.lastDm = now;
      const p = state.players.get(ws.pid); if (!p) return;
      p.lastSeen = now;
      const item = { t: 'dm', name: p.name, color: p.color, text };
      state.danmaku.push(item);
      if (state.danmaku.length > 60) state.danmaku.shift();
      toScreens(item);
      break;
    }

    // ---- 大屏操作 ----
    case 'mode': {
      if (ws.role !== 'screen') return;
      const mode = ['welcome', 'danmaku', 'race', 'rain', 'vote'].includes(m.mode) ? m.mode : 'welcome';
      state.mode = mode;
      broadcast(modePayload());
      break;
    }
    case 'raceStart': {
      if (ws.role !== 'screen') return;
      const dur = Math.min(Math.max(parseInt(m.dur) || 45, 10), 180);
      state.race = { running: true, endAt: Date.now() + dur * 1000 };
      for (const p of state.players.values()) p.raceScore = 0;
      broadcast({ t: 'raceStart', dur, endAt: state.race.endAt });
      broadcast(modePayload());
      break;
    }
    case 'raceStop': { if (ws.role === 'screen') endRace(); break; }
    case 'race': {
      if (!state.race.running || !ws.pid) return;
      const now = Date.now();
      if (now - ws.lastRace < 200) return;
      ws.lastRace = now;
      const p = state.players.get(ws.pid); if (!p) return;
      p.lastSeen = now;
      p.raceScore += Math.min(Math.max(parseInt(m.n) || 0, 0), 20);
      send(ws, { t: 'raceMe', score: p.raceScore });
      break;
    }
    case 'rainStart': {
      if (ws.role !== 'screen') return;
      const dur = Math.min(Math.max(parseInt(m.dur) || 25, 10), 120);
      state.rain = { running: true, endAt: Date.now() + dur * 1000 };
      for (const p of state.players.values()) p.coins = 0;
      broadcast({ t: 'rainStart', dur, endAt: state.rain.endAt });
      broadcast(modePayload());
      break;
    }
    case 'rainStop': { if (ws.role === 'screen') endRain(); break; }
    case 'coin': {
      if (!state.rain.running || !ws.pid) return;
      const now = Date.now();
      if (now - ws.lastCoin < 120) return;
      ws.lastCoin = now;
      const p = state.players.get(ws.pid); if (!p) return;
      p.lastSeen = now;
      p.coins += Math.min(Math.max(parseInt(m.n) || 0, 0), 8);
      send(ws, { t: 'coinMe', coins: p.coins });
      break;
    }
    case 'voteOpen': {
      if (ws.role !== 'screen') return;
      const title = String(m.title || '').replace(/[<>&"']/g, '').trim().slice(0, 20) || '现场投票';
      let options = Array.isArray(m.options) ? m.options : [];
      options = options.map(s => String(s).replace(/[<>&"']/g, '').trim().slice(0, 10)).filter(Boolean).slice(0, 6);
      if (options.length < 2) { send(ws, { t: 'err', msg: '投票至少需要 2 个选项' }); return; }
      state.vote = { open: true, title, options, counts: options.map(() => 0) };
      state.mode = 'vote';
      broadcast({ t: 'voteOpen', title, options });
      broadcast(modePayload());
      break;
    }
    case 'vote': {
      if (!state.vote.open || !ws.pid) return;
      const p = state.players.get(ws.pid); if (!p) return;
      const idx = parseInt(m.idx);
      if (!(idx >= 0 && idx < state.vote.options.length)) return;
      if (p.voted !== null) { send(ws, { t: 'votedAlready' }); return; }
      p.voted = idx;
      p.lastSeen = Date.now();
      state.vote.counts[idx]++;
      broadcast({ t: 'voteTick', counts: state.vote.counts });
      send(ws, { t: 'voteOk', idx });
      break;
    }
    case 'voteClose': {
      if (ws.role !== 'screen') return;
      if (!state.vote.open) return;
      state.vote.open = false;
      let winner = -1, max = -1;
      state.vote.counts.forEach((v, i) => { if (v > max) { max = v; winner = i; } });
      broadcast({ t: 'voteClose', winner, counts: state.vote.counts });
      broadcast(modePayload());
      break;
    }
    case 'dmClear': {
      if (ws.role !== 'screen') return;
      state.danmaku = [];
      toScreens({ t: 'dmClear' });
      break;
    }
  }
}

const os = require('os');

function lanIPs() {
  const out = [];
  for (const list of Object.values(os.networkInterfaces())) {
    for (const ni of list || []) {
      if (ni.family === 'IPv4' && !ni.internal && !ni.address.startsWith('169.254')) out.push(ni.address);
    }
  }
  return out;
}

server.listen(PORT, () => {
  console.log('嗨现场已启动');
  console.log('  本机大屏:   http://localhost:' + PORT + '/screen');
  lanIPs().forEach(ip => {
    console.log('  现场大屏:   http://' + ip + ':' + PORT + '/screen   <- 投影电脑用这个打开');
    console.log('  手机入口:   http://' + ip + ':' + PORT + '/mobile   <- 现场同一WiFi扫码');
  });
});
