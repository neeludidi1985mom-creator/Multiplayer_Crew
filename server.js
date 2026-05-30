const WebSocket = require("ws");
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

const rooms = {};
let nextId = 2;

wss.on("connection", (ws) => {
    let myId = null;
    let myRoom = null;

    ws.on("message", (data) => {
        let msg;
        try { msg = JSON.parse(data); } catch { return; }

        if (msg.type === "host") {
            myId = 1;
            myRoom = msg.room;
            if (!rooms[myRoom]) rooms[myRoom] = [];
            rooms[myRoom].push({ ws, id: 1 });
            ws.send(JSON.stringify({ type: "joined", id: 1 }));
            console.log("Host created room: " + myRoom);
        }
        else if (msg.type === "join") {
            myRoom = msg.room;
            if (!rooms[myRoom]) {
                ws.send(JSON.stringify({ type: "error", msg: "Room not found" }));
                return;
            }
            myId = nextId++;
            rooms[myRoom].push({ ws, id: myId });
            ws.send(JSON.stringify({ type: "joined", id: myId }));
            broadcast(myRoom, { type: "peer_joined", id: myId }, myId);
            console.log("Peer " + myId + " joined room: " + myRoom);
        }
        else if (msg.to !== undefined) {
            relay(myRoom, msg, myId);
        }
        else {
            broadcast(myRoom, msg, myId);
        }
    });

    ws.on("close", () => {
        if (!myRoom || !rooms[myRoom]) return;
        rooms[myRoom] = rooms[myRoom].filter(p => p.id !== myId);
        broadcast(myRoom, { type: "peer_left", id: myId }, myId);
        if (rooms[myRoom].length === 0) delete rooms[myRoom];
        console.log("Peer " + myId + " left room: " + myRoom);
    });
});

function broadcast(room, msg, excludeId) {
    if (!rooms[room]) return;
    const str = JSON.stringify(msg);
    for (const peer of rooms[room]) {
        if (peer.id !== excludeId && peer.ws.readyState === WebSocket.OPEN)
            peer.ws.send(str);
    }
}

function relay(room, msg, fromId) {
    if (!rooms[room]) return;
    msg.from = fromId;
    const str = JSON.stringify(msg);
    for (const peer of rooms[room]) {
        if (peer.id === msg.to && peer.ws.readyState === WebSocket.OPEN) {
            peer.ws.send(str);
            return;
        }
    }
}

console.log("Relay running on port " + PORT);
