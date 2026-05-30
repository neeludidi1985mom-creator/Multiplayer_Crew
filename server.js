const WebSocket = require("ws");
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// rooms[roomCode] = { host: ws, peers: Map<id, ws> }
const rooms = {};
let nextId = 2;

wss.on("connection", (ws, req) => {
    let myId = null;
    let myRoom = null;

    ws.on("message", (data, isBinary) => {
        // ── Binary = raw Godot game packet, forward to everyone in room ──
        if (isBinary) {
            if (!myRoom || !rooms[myRoom]) return;
            for (const [pid, pws] of rooms[myRoom].peers) {
                if (pid !== myId && pws.readyState === WebSocket.OPEN)
                    pws.send(data, { binary: true });
            }
            // Also forward to host if we are a client
            if (myId !== 1 && rooms[myRoom].host && rooms[myRoom].host.readyState === WebSocket.OPEN)
                rooms[myRoom].host.send(data, { binary: true });
            return;
        }

        // ── Text = signaling JSON ──
        let msg;
        try { msg = JSON.parse(data); } catch { return; }

        if (msg.type === "host") {
            myId = 1;
            myRoom = msg.room;
            rooms[myRoom] = { host: ws, peers: new Map() };
            ws.send(JSON.stringify({ type: "joined", id: 1 }));
            console.log("[+] Host created room: " + myRoom);
        }

        else if (msg.type === "join") {
            myRoom = msg.room;
            if (!rooms[myRoom]) {
                ws.send(JSON.stringify({ type: "error", msg: "Room not found" }));
                return;
            }
            myId = nextId++;
            rooms[myRoom].peers.set(myId, ws);
            ws.send(JSON.stringify({ type: "joined", id: myId }));
            // Tell host a new peer joined
            if (rooms[myRoom].host && rooms[myRoom].host.readyState === WebSocket.OPEN)
                rooms[myRoom].host.send(JSON.stringify({ type: "peer_joined", id: myId }));
            // Tell new peer about all existing peers
            for (const [pid] of rooms[myRoom].peers) {
                if (pid !== myId)
                    ws.send(JSON.stringify({ type: "peer_joined", id: pid }));
            }
            console.log("[+] Peer " + myId + " joined room: " + myRoom);
        }

        else if (msg.type === "ready") {
            // Client tells server it's ready — server sends back confirmation
            if (rooms[myRoom] && rooms[myRoom].host)
                rooms[myRoom].host.send(JSON.stringify({ type: "peer_ready", id: myId }));
        }
    });

    ws.on("close", () => {
        if (!myRoom || !rooms[myRoom]) return;
        if (myId === 1) {
            // Host left — close the room
            for (const [pid, pws] of rooms[myRoom].peers) {
                pws.send(JSON.stringify({ type: "host_left" }));
            }
            delete rooms[myRoom];
        } else {
            rooms[myRoom].peers.delete(myId);
            if (rooms[myRoom].host && rooms[myRoom].host.readyState === WebSocket.OPEN)
                rooms[myRoom].host.send(JSON.stringify({ type: "peer_left", id: myId }));
        }
        console.log("[-] Peer " + myId + " left room: " + myRoom);
    });
});

console.log("Relay running on port " + PORT);
