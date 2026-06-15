const WebSocket = require('ws');
const PORT = process.env.PORT || 8765;
const wss = new WebSocket.Server({ port: PORT });

let clients = new Map();
let nextId = 1;

wss.on('connection', (ws) => {
    const id = nextId++;
    clients.set(id, ws);
    console.log(`Client ${id} connected`);

    // Tell this client their ID
    ws.send(JSON.stringify({ type: 'id', id }));

    // Tell everyone else someone joined
    clients.forEach((client, clientId) => {
        if (clientId !== id && client.readyState === WebSocket.OPEN) {
            client.send(JSON.stringify({ type: 'peer_connected', id }));
        }
    });

    ws.on('message', (data) => {
        // Forward message to all other clients
        clients.forEach((client, clientId) => {
            if (clientId !== id && client.readyState === WebSocket.OPEN) {
                client.send(data);
            }
        });
    });

    ws.on('close', () => {
        clients.delete(id);
        console.log(`Client ${id} disconnected`);
        // Tell everyone else this peer left
        clients.forEach((client) => {
            if (client.readyState === WebSocket.OPEN) {
                client.send(JSON.stringify({ type: 'peer_disconnected', id }));
            }
        });
    });
});

console.log(`Relay server running on port ${PORT}`);
