const WebSocket = require('ws');

const PORT = process.env.PORT || 3001;

// Cleanup dead connections every 30 seconds
const CLEANUP_INTERVAL = 30 * 1000;

console.log('Starting WebSocket server...');

process.on('SIGINT', () => {
    console.log('Shutting down WebSocket server...');
    wss.close(() => {
        console.log('Server closed. Exiting...');
        process.exit(0);
    });
});

const wss = new WebSocket.Server({ 
    port: PORT,
    perMessageDeflate: false, // Disable compression for simpler debugging
    clientTracking: true, // Enable built-in client tracking
    backlog: 100, // Allow more pending connections
    maxPayload: 50 * 1024 // 50KB max message size
});

// sessions: code -> { host: ws, guests: Set<ws> }
const sessions = new Map()

function sendSafe(ws, obj) {
  try {
    ws.send(JSON.stringify(obj))
  } catch (e) {
    // ignore
  }
}

wss.on('listening', () => {
    console.log(`WebSocket server is listening on port ${PORT}`);
});

wss.on('error', (error) => {
    console.error('WebSocket server error:', error);
});

// Clean up dead connections periodically
setInterval(() => {
    wss.clients.forEach((ws) => {
        if (!ws.isAlive) {
            console.log('Terminating inactive client');
            return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
    });
}, CLEANUP_INTERVAL);

wss.on('connection', function connection(ws, req) {
    ws.isAlive = true;
    ws.on('pong', () => { ws.isAlive = true; });
    console.log('New client connected from:', req.socket.remoteAddress);
  ws.on('message', function incoming(message) {
    let msg
    try { msg = JSON.parse(message) } catch (e) { return }
    const { action, code, payload } = msg
    if (!action) return

    if (action === 'HOST_CREATE') {
      if (!code) return
      let sess = sessions.get(code)
      if (!sess) {
        sess = { host: ws, guests: new Set() }
        sessions.set(code, sess)
        ws.__sessionCode = code
        ws.__isHost = true
        console.log('Host created session', code)
        // confirm to host
        sendSafe(ws, { action: 'HOST_CREATED', code })
      } else {
        // Replace host
        sess.host = ws
        ws.__sessionCode = code
        ws.__isHost = true
        console.log('Host replaced for session', code)
        sendSafe(ws, { action: 'HOST_CREATED', code })
      }
      return
    }

    if (action === 'JOIN') {
      if (!code) return
      const sess = sessions.get(code)
      if (!sess || !sess.host) {
        sendSafe(ws, { action: 'ERROR', message: 'Session not found' })
        return
      }
      sess.guests.add(ws)
      ws.__sessionCode = code
      ws.__isHost = false
      console.log('Guest joined session', code)
      // confirm to guest
      sendSafe(ws, { action: 'JOINED', code })
      // notify host
      sendSafe(sess.host, { action: 'GUEST_JOINED' })
      return
    }

    if (action === 'REQUEST_STATE') {
      if (!code) return
      const sess = sessions.get(code)
      if (!sess || !sess.host) return
      // forward the request to host
      sendSafe(sess.host, { action: 'REQUEST_STATE' })
      return
    }

    if (action === 'HOST_STATE') {
      if (!code) return
      const sess = sessions.get(code)
      if (!sess) return
      // send to all guests
      for (const g of sess.guests) sendSafe(g, { action: 'HOST_STATE', payload })
      return
    }

    if (action === 'UPDATE') {
      if (!code) return
      const sess = sessions.get(code)
      if (!sess) return
      // broadcast to everyone in session except sender
      if (sess.host && sess.host !== ws) sendSafe(sess.host, { action: 'UPDATE', payload })
      for (const g of sess.guests) if (g !== ws) sendSafe(g, { action: 'UPDATE', payload })
      return
    }
  })

  ws.on('close', function() {
    const code = ws.__sessionCode
    if (!code) return
    const sess = sessions.get(code)
    if (!sess) return
    if (ws.__isHost) {
      // remove host, notify guests
      sess.host = null
      for (const g of sess.guests) sendSafe(g, { action: 'HOST_DISCONNECTED' })
      sessions.delete(code)
      console.log('Host disconnected, session removed', code)
    } else {
      sess.guests.delete(ws)
      console.log('Guest disconnected from', code)
    }
  })
})

console.log(`WebSocket relay server running on ws://localhost:${PORT}`)
