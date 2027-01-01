/**
 * PromptBench server: serves index.html and relays the live quiz over WebSockets.
 * Sessions live in memory, so restarting or redeploying ends any quiz in progress.
 */
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const GRACE_MS = 1000;                 // lets last-instant answers arrive before scoring
const PING_MS = 10000;                 // a silent connection is dropped after two missed pings
const IDLE_MS = 2 * 60 * 60 * 1000;    // abandoned sessions are deleted after this long
const MAX_SESSIONS = 500;
const MAX_PLAYERS = 500;

const sessions = new Map(); // pin -> session

/** True for a list naming each of the four symbols exactly once. */
const isOrder = (v) => Array.isArray(v) && v.length === 4 && [0, 1, 2, 3].every((i) => v.includes(i));
/** An answer is one symbol, or all four in sequence for a step-order question. */
const validChoice = (type, v) => (type === "order" ? isOrder(v) : [0, 1, 2, 3].includes(v));

/* ───────────────────────────── HTTP ───────────────────────────── */
const server = http.createServer((req, res) => {
  const route = req.url.split("?")[0];
  if (route === "/healthz") return res.writeHead(200, { "content-type": "text/plain" }).end("ok");
  // Only the page is public. Nothing else on disk is ever served.
  if (route !== "/" && route !== "/index.html") return res.writeHead(404, { "content-type": "text/plain" }).end("Not found");
  fs.readFile(path.join(__dirname, "index.html"), (err, html) => {
    if (err) return res.writeHead(500).end("index.html is missing");
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-cache" }).end(html);
  });
});

/* ───────────────────────────── State views ────────────────────── */
const send = (ws, msg) => { if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(msg)); };
const connected = (s) => [...s.players.values()].filter((p) => p.ws);
const standings = (s) => [...s.players.values()]
  .sort((a, b) => b.score - a.score || b.correctCount - a.correctCount || a.joinedAt - b.joinedAt)
  .map((p) => ({ id: p.id, n: p.name, s: p.score, c: p.correctCount }));

const gameView = (s) => ({
  pin: s.pin, status: s.status, type: s.type, questionIndex: s.questionIndex, totalQuestions: s.totalQuestions,
  roundId: s.roundId, timeLimit: s.timeLimit, correctIndex: s.correctIndex, reveal: s.reveal,
  standings: s.standings, playerCount: connected(s).length,
  msLeft: s.status === "question" ? s.startedAt + s.timeLimit * 1000 - Date.now() : 0
});

function pushHost(s) {
  send(s.host, {
    t: "host",
    game: gameView(s),
    players: [...s.players.values()].map((p) => ({ id: p.id, name: p.name, joinedAt: p.joinedAt, connected: !!p.ws })),
    answered: [...s.answers.keys()].map((token) => s.players.get(token)?.id).filter(Boolean)
  });
}
function pushPlayer(s, p, game = gameView(s)) {
  const { id, name, score, streak, correctCount, last } = p;
  send(p.ws, { t: "player", game, me: { id, name, score, streak, correctCount, last } });
}
function pushAll(s) {
  pushHost(s);
  const game = gameView(s);
  for (const p of s.players.values()) pushPlayer(s, p, game);
}
/** Someone joined, left or dropped. Phones only show the head count in the lobby. */
function rosterChanged(s) {
  if (s.status === "lobby") pushAll(s);
  else pushHost(s);
  revealIfEveryoneAnswered(s);
}

/* ───────────────────────────── Game logic ─────────────────────── */
function startQuestion(s, { index, total, time, correct, type }) {
  type = type === "order" ? "order" : "choice";
  total = Math.round(Number(total));
  const expected = s.status === "lobby" ? 0 : s.status === "reveal" || s.status === "leaderboard" ? s.questionIndex + 1 : -1;
  if (index !== expected || !(index < total) || !validChoice(type, correct)) throw new Error("That question can't be started now.");
  clearTimeout(s.timer);
  Object.assign(s, {
    status: "question", type, questionIndex: index, totalQuestions: total, roundId: crypto.randomUUID(),
    timeLimit: Math.min(600, Math.max(3, Math.round(Number(time)) || 20)),
    correct, correctIndex: null, reveal: null, startedAt: Date.now()
  });
  s.answers.clear();
  s.timer = setTimeout(() => reveal(s), s.timeLimit * 1000 + GRACE_MS);
  pushAll(s);
}

function reveal(s) {
  if (s.status !== "question") return;
  clearTimeout(s.timer);
  const total = s.timeLimit * 1000;
  const distribution = [0, 0, 0, 0];
  let fastest = null;
  for (const [token, p] of s.players) {
    const a = s.answers.get(token);
    const right = !!a && (s.type === "order" ? a.choice.every((c, i) => c === s.correct[i]) : a.choice === s.correct);
    const points = right ? Math.round(200 + 800 * (1 - a.elapsedMs / total)) : 0;
    // Multiple choice counts votes per symbol; step order counts correct placements per step.
    if (a && s.type === "order") a.choice.forEach((c, i) => { if (c === s.correct[i]) distribution[i]++; });
    else if (a) distribution[a.choice]++;
    p.score += points;
    p.streak = right ? p.streak + 1 : 0;
    p.correctCount += right ? 1 : 0;
    p.last = { roundId: s.roundId, answered: !!a, correct: right, points, elapsedMs: a ? a.elapsedMs : null };
    if (right && (!fastest || a.elapsedMs < fastest.elapsedMs)) fastest = { id: p.id, name: p.name, elapsedMs: a.elapsedMs, points };
  }
  s.status = "reveal";
  s.correctIndex = s.correct;
  s.reveal = { distribution, fastest };
  s.standings = standings(s);
  pushAll(s);
}

function revealIfEveryoneAnswered(s) {
  if (s.status !== "question" || !s.answers.size) return;
  const online = [...s.players].filter(([, p]) => p.ws);
  if (online.length && online.every(([token]) => s.answers.has(token))) reveal(s);
}

function resetGame(s) {
  if (s.status === "question") throw new Error("Reveal the question first.");
  Object.assign(s, { status: "lobby", questionIndex: -1, roundId: null, correctIndex: null, reveal: null, standings: [] });
  s.answers.clear();
  for (const p of s.players.values()) Object.assign(p, { score: 0, streak: 0, correctCount: 0, last: null });
  pushAll(s);
}

function endSession(s) {
  clearTimeout(s.timer);
  sessions.delete(s.pin);
  for (const p of s.players.values()) {
    if (!p.ws) continue;
    send(p.ws, { t: "ended" });
    p.ws.seat = null;
  }
  if (s.host) s.host.seat = null;
}

/* ───────────────────────────── Connections ────────────────────── */
/** Detaches a socket from whatever session it was sitting in. */
function release(ws) {
  const seat = ws.seat;
  ws.seat = null;
  if (!seat) return;
  const s = sessions.get(seat.pin);
  if (!s) return;
  s.touchedAt = Date.now();
  if (seat.role === "host") {
    if (s.host === ws) s.host = null;
  } else {
    const p = s.players.get(seat.token);
    if (p && p.ws === ws) { p.ws = null; rosterChanged(s); }
  }
}

/** Gives a socket a seat. An older tab holding the same seat is told to step back. */
function takeSeat(ws, s, role, token) {
  release(ws);
  const holder = role === "host" ? s : s.players.get(token);
  const key = role === "host" ? "host" : "ws";
  const old = holder[key];
  if (old && old !== ws) { send(old, { t: "kicked" }); old.seat = null; }
  holder[key] = ws;
  ws.seat = { pin: s.pin, role, token };
  s.touchedAt = Date.now();
}

const gone = () => Object.assign(new Error("This session no longer exists."), { code: "gone" });
const cleanName = (v) => String(v ?? "").trim().replace(/\s+/g, " ").slice(0, 20);
const validToken = (v) => typeof v === "string" && v.length >= 16 && v.length <= 64;

/** Handles one request. Returns the reply data, plus state to push after the reply. */
function handle(ws, m) {
  if (m.t === "create") {
    if (!validToken(m.token)) throw new Error("Bad request.");
    if (sessions.size >= MAX_SESSIONS) throw new Error("The server is full. Try again later.");
    let pin;
    do { pin = String(crypto.randomInt(100000, 1000000)); } while (sessions.has(pin));
    const s = {
      pin, hostToken: m.token, host: null, status: "lobby", type: "choice", questionIndex: -1, totalQuestions: Math.round(Number(m.total)) || 0,
      roundId: null, timeLimit: 0, correct: null, correctIndex: null, reveal: null, standings: [],
      players: new Map(), answers: new Map(), startedAt: 0, timer: null, touchedAt: Date.now()
    };
    sessions.set(pin, s);
    takeSeat(ws, s, "host", m.token);
    return { data: { pin }, after: () => pushHost(s) };
  }

  if (m.t === "join") {
    const s = sessions.get(m.pin);
    if (!s) throw new Error("No live session found for that code.");
    if (!validToken(m.token)) throw new Error("Bad request.");
    if (m.token === s.hostToken) throw new Error("This tab hosts that session. Join from another tab or device.");
    const name = cleanName(m.name);
    if (!name) throw new Error("Enter a display name.");
    let p = s.players.get(m.token);
    if (p) p.name = name;
    else {
      if (s.players.size >= MAX_PLAYERS) throw new Error("This session is full.");
      p = { id: crypto.randomUUID().slice(0, 8), name, score: 0, streak: 0, correctCount: 0, last: null, joinedAt: Date.now(), ws: null };
      s.players.set(m.token, p);
    }
    takeSeat(ws, s, "player", m.token);
    return { data: { id: p.id, name }, after: () => { rosterChanged(s); pushPlayer(s, p); } };
  }

  if (m.t === "resume") {
    const s = sessions.get(m.pin);
    if (!s) throw gone();
    if (m.role === "host") {
      if (m.token !== s.hostToken) throw gone();
      takeSeat(ws, s, "host", m.token);
      return { data: {}, after: () => pushHost(s) };
    }
    const p = s.players.get(m.token);
    if (!p) throw gone();
    takeSeat(ws, s, "player", m.token);
    return { data: { id: p.id, name: p.name }, after: () => { rosterChanged(s); pushPlayer(s, p); } };
  }

  const seat = ws.seat;
  const s = seat && sessions.get(seat.pin);
  if (!s) throw gone();
  s.touchedAt = Date.now();

  if (seat.role === "player") {
    const p = s.players.get(seat.token);
    if (m.t === "answer") {
      const total = s.timeLimit * 1000, since = Date.now() - s.startedAt;
      if (s.status !== "question" || m.roundId !== s.roundId || since > total + GRACE_MS) throw new Error("That round is closed.");
      if (!validChoice(s.type, m.choice)) throw new Error("Bad request.");
      if (!s.answers.has(seat.token)) {
        // The phone's own stopwatch counts, but it can never exceed what the server saw.
        const elapsedMs = Math.max(0, Math.min(total, since, Number(m.elapsedMs) || 0));
        s.answers.set(seat.token, { choice: m.choice, elapsedMs });
        pushHost(s);
        revealIfEveryoneAnswered(s);
      }
      return { data: {} };
    }
    if (m.t === "leave" && p) {
      s.players.delete(seat.token);
      s.answers.delete(seat.token);
      ws.seat = null;
      rosterChanged(s);
      return { data: {} };
    }
    throw new Error("Bad request.");
  }

  switch (m.t) {
    case "start": startQuestion(s, m); break;
    case "reveal": reveal(s); break;
    case "leaderboard":
      if (s.status === "reveal") { s.status = "leaderboard"; pushAll(s); }
      break;
    case "podium":
      if (s.status === "reveal" || s.status === "leaderboard") { s.status = "podium"; pushAll(s); }
      break;
    case "again": resetGame(s); break;
    case "deck":
      if (s.status === "lobby") { s.totalQuestions = Math.round(Number(m.total)) || 0; pushAll(s); }
      break;
    case "end": endSession(s); break;
    default: throw new Error("Bad request.");
  }
  return { data: {} };
}

const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 16 * 1024 });
wss.on("connection", (ws) => {
  ws.alive = true;
  ws.seat = null;
  ws.on("pong", () => { ws.alive = true; });
  ws.on("error", () => ws.terminate());
  ws.on("close", () => release(ws));
  ws.on("message", (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== "object") return;
    try {
      const { data, after } = handle(ws, m);
      send(ws, { t: "ack", rid: m.rid, ok: true, data });
      after?.();
    } catch (err) {
      send(ws, { t: "ack", rid: m.rid, ok: false, error: err.message, code: err.code });
    }
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, PING_MS);

setInterval(() => {
  for (const s of sessions.values()) {
    if (!s.host && !connected(s).length && Date.now() - s.touchedAt > IDLE_MS) endSession(s);
  }
}, 10 * 60 * 1000);

server.listen(PORT, () => console.log(`PromptBench running at http://localhost:${PORT}`));
