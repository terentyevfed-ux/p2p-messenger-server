interface ConnectedPeer {
  id: string;
  ws: any;
  connectedAt: number;
}

const peers = new Map<string, ConnectedPeer>();

function log(msg: string, ...args: any[]) {
  console.log(`[${new Date().toISOString()}] ${msg}`, ...args);
}

function broadcastPeerList() {
  const peerIds = Array.from(peers.keys());
  const message = JSON.stringify({
    type: 'peer-list',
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

function sendToPeer(peerId: string, message: any) {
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

const server = Bun.serve({
  port: 3000,
  
  fetch(req, server) {
    const url = new URL(req.url);
    
    if (url.pathname === '/health') {
      return new Response(JSON.stringify({
        status: 'ok',
        peers: peers.size,
        uptime: process.uptime(),
      }), {
        headers: { 'Content-Type': 'application/json' },
      });
    }
    
    if (url.pathname === '/ws') {
      const upgraded = server.upgrade(req, {
        data: { connectedAt: Date.now() },
      });
      
      if (!upgraded) {
        return new Response('WebSocket upgrade failed', { status: 400 });
      }
      return undefined;
    }
    
    return new Response('P2P Messenger Signal Server', { status: 200 });
  },
  
  websocket: {
    open(ws) {
      log('New WebSocket connection');
    },
    
    message(ws, messageRaw) {
      try {
        const message = JSON.parse(
          typeof messageRaw === 'string' 
            ? messageRaw 
            : new TextDecoder().decode(messageRaw)
        );
        
        switch (message.type) {
          case 'register': {
            const peerId = message.payload?.peerId;
            
            if (!peerId || typeof peerId !== 'string') {
              ws.send(JSON.stringify({
                type: 'error',
                payload: { message: 'Invalid peerId' },
                timestamp: Date.now(),
              }));
              return;
            }
            
            if (peers.has(peerId)) {
              ws.send(JSON.stringify({
                type: 'error',
                payload: { message: 'Peer ID already taken' },
                timestamp: Date.now(),
              }));
              return;
            }
            
            peers.set(peerId, {
              id: peerId,
              ws: ws,
              connectedAt: Date.now(),
            });
            
            (ws as any).peerId = peerId;
            
            log(`Peer registered: ${peerId} (total: ${peers.size})`);
            
            peers.forEach((peer, id) => {
              if (id !== peerId) {
                sendToPeer(id, {
                  type: 'peer-joined',
                  payload: { peerId },
                  timestamp: Date.now(),
                });
              }
            });
            
            broadcastPeerList();
            break;
          }
          
          case 'offer':
          case 'answer':
          case 'ice-candidate': {
            const targetId = message.to;
            const senderId = (ws as any).peerId;
            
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
                type: 'error',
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
        log('Failed to parse message:', e);
      }
    },
    
    close(ws, code, reason) {
      const peerId = (ws as any).peerId;
      
      if (peerId && peers.has(peerId)) {
        peers.delete(peerId);
        log(`Peer disconnected: ${peerId} (total: ${peers.size})`);
        
        peers.forEach((peer, id) => {
          sendToPeer(id, {
            type: 'peer-left',
            payload: { peerId },
            timestamp: Date.now(),
          });
        });
        
        broadcastPeerList();
      }
    },
    
    drain(ws) {
      log('WebSocket backpressure relieved');
    },
  },
});

log(`Signal server running on http://localhost:${server.port}`);

setInterval(() => {
  peers.forEach((peer, id) => {
    try {
      peer.ws.send(JSON.stringify({ type: 'ping', timestamp: Date.now() }));
    } catch (e) {
      log(`Removing dead peer: ${id}`);
      peers.delete(id);
      broadcastPeerList();
    }
  });
}, 30000);
