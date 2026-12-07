// PhoneGyro public relay (for published Roblox games)
//
// Phone  --WebSocket-->  this relay  <--HTTPS polling--  Roblox server
//
// Deploy: any Node host with HTTPS (Render, Railway, Fly.io, ...)
//   npm init -y && npm i ws
//   RELAY_KEY=<long random secret> node relay-live.js
// Then in ServerScriptService.PhoneGyroBridge set RELAY_HTTP, RELAY_KEY and PHONE_URL.
// The phone page must connect to  wss://<your-host>/phone?room=<CODE>
// (put the phone page next to this file as phone.html and it is served at "/").

const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const KEY = process.env.RELAY_KEY || "";
if (!KEY) console.warn("WARNING: RELAY_KEY is not set - /poll will reject every request");

const MAX_QUEUE = 400;
const rooms = new Map(); // CODE -> { queue: string[], phones: Set<ws>, seen: number }
const CODE_RE = /^[A-Z0-9]{4,8}$/;

function room(code) {
	let r = rooms.get(code);
	if (!r) {
		r = { queue: [], phones: new Set(), seen: Date.now() };
		rooms.set(code, r);
	}
	r.seen = Date.now();
	return r;
}

const server = http.createServer((req, res) => {
	if (req.method === "POST" && req.url === "/poll") {
		if (!KEY || req.headers["x-relay-key"] !== KEY) {
			res.writeHead(401).end();
			return;
		}
		let body = "";
		req.on("data", (c) => {
			body += c;
			if (body.length > 64 * 1024) req.destroy();
		});
		req.on("end", () => {
			let data;
			try {
				data = JSON.parse(body);
			} catch {
				res.writeHead(400).end();
				return;
			}
			const out = {};
			for (const [code, v] of Object.entries((data && data.rooms) || {})) {
				if (!CODE_RE.test(code)) continue;
				const r = room(code);
				// status / acks going back to the phone
				for (const m of ((v && v.up) || []).slice(0, 8)) {
					const s = JSON.stringify(m);
					for (const ws of r.phones) if (ws.readyState === 1) ws.send(s);
				}
				out[code] = r.queue.splice(0); // drain
			}
			res.writeHead(200, { "Content-Type": "application/json" });
			res.end(JSON.stringify({ rooms: out }));
		});
		return;
	}

	if (req.method === "GET" && (req.url === "/" || req.url.startsWith("/?"))) {
		const f = path.join(__dirname, "phone.html");
		if (fs.existsSync(f)) {
			res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
			res.end(fs.readFileSync(f));
		} else {
			res.writeHead(200, { "Content-Type": "text/plain" });
			res.end("PhoneGyro relay is running (add phone.html next to relay-live.js to serve the phone page)");
		}
		return;
	}
	res.writeHead(404).end();
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 4096 });

server.on("upgrade", (req, socket, head) => {
	const u = new URL(req.url, "http://x");
	const code = (u.searchParams.get("room") || "").toUpperCase();
	if (u.pathname !== "/phone" || !CODE_RE.test(code)) {
		socket.destroy();
		return;
	}
	wss.handleUpgrade(req, socket, head, (ws) => {
		const r = room(code);
		r.phones.add(ws);
		ws.on("message", (buf) => {
			const str = buf.toString();
			if (str.startsWith('{"t":"p"')) {
				if (ws.readyState === 1) ws.send('{"t":"pong"' + str.slice(8));
				return;
			}
			let m;
			try {
				m = JSON.parse(str);
			} catch {
				return;
			}
			if (!m || !["o", "m", "e", "s"].includes(m.t)) return;
			// "t" must stay the first key: the Roblox bridge routes on the first 8 characters
			r.queue.push(JSON.stringify({ t: m.t, ...m, ts: Date.now() }));
			r.seen = Date.now();
			if (r.queue.length > MAX_QUEUE) {
				// drop the oldest orientation samples first, never events
				const i = r.queue.findIndex((s) => s.startsWith('{"t":"o"'));
				r.queue.splice(i >= 0 ? i : 0, 1);
			}
		});
		ws.on("close", () => r.phones.delete(ws));
		ws.on("error", () => r.phones.delete(ws));
	});
});

setInterval(() => {
	const cutoff = Date.now() - 10 * 60 * 1000;
	for (const [code, r] of rooms) if (r.seen < cutoff && r.phones.size === 0) rooms.delete(code);
}, 60 * 1000);

server.listen(PORT, () => console.log("PhoneGyro relay on :" + PORT));
