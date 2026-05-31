// =============================================================================
// Dark Forest WebRTC signaling server
//
// Tiny WebSocket relay. Two browser peers connect with the same 6-character
// "room code"; this server forwards their WebRTC handshake messages (offer,
// answer, ICE candidates) between them. After the handshake completes the
// peers talk directly — this server is OUT of the path.
//
// No game state ever passes through here. Snapshot RPCs, moves, etc. all
// flow peer-to-peer over the WebRTC data channel.
// =============================================================================

const WebSocket = require('ws');
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// room_code (uppercase) -> Set<WebSocket>
const rooms = new Map();

function send(ws, obj) {
	if (ws.readyState !== WebSocket.OPEN) return;
	ws.send(JSON.stringify(obj));
}

wss.on('connection', (ws) => {
	ws.room = null;
	ws.peerId = null;

	ws.on('message', (raw) => {
		let msg;
		try { msg = JSON.parse(raw.toString()); } catch (e) { return; }

		// JOIN: client requests to enter a room with a given code. Server
		// assigns peerId 1 (first in) or 2 (second in). Room max = 2.
		if (msg.type === 'join') {
			const room = String(msg.room || '').toUpperCase();
			if (!room) {
				send(ws, { type: 'error', reason: 'missing room code' });
				return;
			}
			const peers = rooms.get(room) || new Set();
			if (peers.size >= 2) {
				send(ws, { type: 'room_full' });
				return;
			}
			ws.room = room;
			ws.peerId = peers.size + 1;
			peers.add(ws);
			rooms.set(room, peers);
			send(ws, { type: 'joined', id: ws.peerId });
			console.log(`[room ${room}] peer ${ws.peerId} joined  (room size: ${peers.size})`);

			// When two are present, signal both to start the WebRTC handshake.
			// peerId 1 (the host) will create the offer; peerId 2 answers.
			if (peers.size === 2) {
				for (const p of peers) {
					send(p, { type: 'ready', your_id: p.peerId });
				}
			}
			return;
		}

		// RELAY: WebRTC handshake messages (offer / answer / candidate) get
		// forwarded to the OTHER peer in the room without inspection.
		if (msg.type === 'offer' || msg.type === 'answer' || msg.type === 'candidate') {
			const peers = rooms.get(ws.room);
			if (!peers) return;
			for (const p of peers) {
				if (p !== ws) send(p, msg);
			}
			return;
		}
	});

	ws.on('close', () => {
		if (!ws.room) return;
		const peers = rooms.get(ws.room);
		if (!peers) return;
		peers.delete(ws);
		if (peers.size === 0) {
			rooms.delete(ws.room);
			console.log(`[room ${ws.room}] empty — closed`);
		} else {
			for (const p of peers) send(p, { type: 'peer_left' });
			console.log(`[room ${ws.room}] peer ${ws.peerId} left`);
		}
	});
});

console.log(`Dark Forest signaling server listening on port ${PORT}`);
