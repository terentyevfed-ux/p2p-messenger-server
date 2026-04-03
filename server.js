import { WebSocketServer } from "ws";
import http from "http";

const peers = new Map();

function log(msg, ...args) {
  console.log(`[${new Date().toISOString()}] ${msg}`, ...args);
}

function broadcastPeerList() {
  const peerIds = Array.from(peers.keys());
  const message = JSON.stringify({
    type: "peer-list",
    payload: { peers: peerIds },
    timestamp: Date.now(),
  });

  peers.forEach((peer) => {
    try {
      peer.ws.send(message);
    } catch (e) {
      log(`Failed to send peer list to ${peer.id}`);
    }
  });
}

function sendToPeer(peerId, message) {
  const peer = peers.get(peerId);
  if (!peer) {
    log(`Peer ${peerId} not found`);
    return false;
  }
  try {
    peer.ws.send(JSON.stringify(message));
    return true;
  } catch (e) {
    log(`Failed to send to ${peerId}:`, e);
    return false;
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      status: "ok",
      peers: peers.size,
      uptime: process.uptime(),
    }));
  } else {
    res.writeHead(200);
    res.end("P2P Messenger Signal Server");
  }
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  log("New WebSocket connection");

  ws.on("message", (messageRaw) => {
    try {
      const message = JSON.parse(messageRaw.toString());

      switch (message.type) {
        case "register": {
          const peerId = message.payload?.peerId;

          if (!peerId || typeof peerId !== "string") {
            ws.send(JSON.stringify({
              type: "error",
              payload: { message: "Invalid peerId" },
              timestamp: Date.now(),
            }));
            return;
          }

          if (peers.has(peerId)) {
            ws.send(JSON.stringify({
              type: "error",
              payload: { message: "Peer ID already taken" },
              timestamp: Date.now(),
            }));
            return;
          }

          peers.set(peerId, {
            id: peerId,
            ws: ws,
            connectedAt: Date.now(),
          });

          ws.peerId = peerId;

          log(`Peer registered: ${peerId} (total: ${peers.size})`);

          peers.forEach((peer, id) => {
            if (id !== peerId) {
              sendToPeer(id, {
                type: "peer-joined",
                payload: { peerId },
                timestamp: Date.now(),
              });
            }
          });

          broadcastPeerList();
          break;
        }

        case "offer":
        case "answer":
        case "ice-candidate": {
          const targetId = message.to;
          const senderId = ws.peerId;

          if (!targetId || !senderId) {
            log(`Invalid relay message: missing to/from`);
            return;
          }

          const success = sendToPeer(targetId, {
            ...message,
            from: senderId,
            timestamp: Date.now(),
          });

          if (!success) {
            sendToPeer(senderId, {
              type: "error",
              payload: { message: `Peer ${targetId} not reachable` },
              timestamp: Date.now(),
            });
          }

          log(`Relayed ${message.type}: ${senderId} -> ${targetId}`);
          break;
        }

        default:
          log(`Unknown message type: ${message.type}`);
      }
    } catch (e) {
      log("Failed to parse message:", e);
    }
  });

  ws.on("close", () => {
    const peerId = ws.peerId;

    if (peerId && peers.has(peerId)) {
      peers.delete(peerId);
      log(`Peer disconnected: ${peerId} (total: ${peers.size})`);

      peers.forEach((peer, id) => {
        sendToPeer(id, {
          type: "peer-left",
          payload: { peerId },
          timestamp: Date.now(),
        });
      });

      broadcastPeerList();
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  log(`Signal server running on port ${PORT}`);
});

setInterval(() => {
  peers.forEach((peer, id) => {
    try {
      peer.ws.send(JSON.stringify({ type: "ping", timestamp: Date.now() }));
    } catch (e) {
      log(`Removing dead peer: ${id}`);
      peers.delete(id);
      broadcastPeerList();
    }
  });
}, 30000);
