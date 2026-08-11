/**
 * FocusLounge - Multi-user WebSocket & Static File Web Server
 * Serves the frontend web pages and handles WebSocket synchronization.
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

// Server configuration
const PORT = process.env.PORT || 3000;

// In-memory Room State Cache
const roomState = {
  timer: {
    duration: 25 * 60,
    totalDuration: 25 * 60,
    phase: 'focus',
    status: 'idle',
    endTime: null
  },
  members: {}, // Keyed by unique connection ID: { name, color, activeTask, timerProgress, status, phase }
  chatHistory: [] // Cache of last 30 messages/events
};

// Create HTTP server that serves frontend static files
const server = http.createServer((req, res) => {
  // Prevent directory traversal attacks
  let safeUrl = req.url.split('?')[0]; // remove query strings
  let filePath = safeUrl === '/' ? '/index.html' : safeUrl;
  filePath = path.join(__dirname, filePath.replace(/\.\./g, ''));

  // Content-Type mapping
  const extname = path.extname(filePath).toLowerCase();
  let contentType = 'text/html';
  
  switch (extname) {
    case '.css':
      contentType = 'text/css';
      break;
    case '.js':
      contentType = 'application/javascript';
      break;
    case '.png':
      contentType = 'image/png';
      break;
    case '.jpg':
    case '.jpeg':
      contentType = 'image/jpeg';
      break;
    case '.svg':
      contentType = 'image/svg+xml';
      break;
    case '.ico':
      contentType = 'image/x-icon';
      break;
  }

  // Read and serve the file
  fs.readFile(filePath, (err, content) => {
    if (err) {
      if (err.code === 'ENOENT') {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        res.end('404 File Not Found');
      } else {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end(`500 Server Error: ${err.code}`);
      }
    } else {
      res.writeHead(200, { 
        'Content-Type': contentType,
        'Access-Control-Allow-Origin': '*' // allow cross-origin testing
      });
      res.end(content, 'utf-8');
    }
  });
});

// Setup WebSocket server over the HTTP server
const wss = new WebSocket.Server({ server });

// Helper to broadcast to all connected clients
function broadcast(message, excludeWs = null) {
  const payload = JSON.stringify(message);
  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN && client !== excludeWs) {
      client.send(payload);
    }
  });
}

// Helper to cache feed messages
function addFeedMessage(msg) {
  roomState.chatHistory.push(msg);
  if (roomState.chatHistory.length > 30) {
    roomState.chatHistory.shift();
  }
}

wss.on('connection', (ws) => {
  const socketId = Math.random().toString(36).substring(2, 11);
  console.log(`[SYS] Client connected. Session ID: ${socketId}`);

  ws.send(JSON.stringify({
    type: 'ROOM_STATE',
    socketId: socketId,
    timer: roomState.timer,
    members: roomState.members,
    chatHistory: roomState.chatHistory
  }));

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message);
      
      switch (data.type) {
        case 'JOIN_ROOM':
          console.log(`[JOIN] ${data.member.name} (ID: ${socketId}) joined.`);
          roomState.members[socketId] = data.member;
          
          const joinMsg = {
            type: 'SYSTEM_FEED',
            text: `${data.member.name} joined the room over the network.`,
            timestamp: Date.now()
          };
          addFeedMessage(joinMsg);
          
          broadcast({
            type: 'MEMBER_JOINED',
            socketId: socketId,
            member: data.member,
            feedMsg: joinMsg
          });
          break;

        case 'MEMBER_UPDATE':
          if (roomState.members[socketId]) {
            roomState.members[socketId] = data.member;
            broadcast({
              type: 'MEMBER_UPDATED',
              socketId: socketId,
              member: data.member
            });
          }
          break;

        case 'TIMER_START':
          console.log(`[TIMER] Started. End: ${data.endTime}`);
          roomState.timer.status = 'running';
          roomState.timer.endTime = data.endTime;
          roomState.timer.duration = data.duration;
          roomState.timer.totalDuration = data.totalDuration;
          roomState.timer.phase = data.phase;

          broadcast({
            type: 'TIMER_STARTED',
            socketId: socketId,
            endTime: data.endTime,
            duration: data.duration,
            totalDuration: data.totalDuration,
            phase: data.phase
          }, ws);
          break;

        case 'TIMER_PAUSE':
          console.log(`[TIMER] Paused.`);
          roomState.timer.status = 'paused';
          roomState.timer.endTime = null;
          roomState.timer.duration = data.duration;

          broadcast({
            type: 'TIMER_PAUSED',
            socketId: socketId,
            duration: data.duration
          }, ws);
          break;

        case 'TIMER_RESET':
          console.log(`[TIMER] Reset.`);
          roomState.timer.status = 'idle';
          roomState.timer.endTime = null;
          roomState.timer.duration = data.duration;

          broadcast({
            type: 'TIMER_RESETTED',
            socketId: socketId,
            duration: data.duration
          }, ws);
          break;

        case 'CHAT_MESSAGE':
          console.log(`[CHAT] ${data.sender}: ${data.text}`);
          const chatMsg = {
            type: 'CHAT_MESSAGE',
            sender: data.sender,
            text: data.text,
            color: data.color,
            socketId: socketId,
            timestamp: Date.now()
          };
          addFeedMessage(chatMsg);
          broadcast(chatMsg, ws);
          break;

        case 'VOICE_NOTE':
          console.log(`[VOICE] Voice note from ${data.sender} (${data.duration}s)`);
          const voiceMsg = {
            type: 'VOICE_NOTE',
            sender: data.sender,
            color: data.color,
            audioData: data.audioData,
            duration: data.duration,
            socketId: socketId,
            timestamp: Date.now()
          };
          
          const voiceFeedMsg = {
            type: 'SYSTEM_FEED',
            text: `🎙️ ${data.sender} sent a network voice note (${data.duration}s).`,
            timestamp: Date.now()
          };
          addFeedMessage(voiceFeedMsg);
          broadcast(voiceMsg, ws);
          break;

        case 'HEARTBEAT':
          ws.send(JSON.stringify({ type: 'HEARTBEAT_ACK' }));
          break;
      }
    } catch (e) {
      console.error('[ERR] Failed parsing socket message:', e);
    }
  });

  ws.on('close', () => {
    if (roomState.members[socketId]) {
      const departureName = roomState.members[socketId].name;
      console.log(`[SYS] Client disconnected: ${departureName} (ID: ${socketId})`);
      
      delete roomState.members[socketId];
      
      const leaveMsg = {
        type: 'SYSTEM_FEED',
        text: `${departureName} disconnected.`,
        timestamp: Date.now()
      };
      addFeedMessage(leaveMsg);

      broadcast({
        type: 'MEMBER_LEFT',
        socketId: socketId,
        feedMsg: leaveMsg
      });
    }
  });
});

// Start listening
server.listen(PORT, () => {
  console.log(`====================================================`);
  console.log(`FocusLounge Web Server hosting static files & WS sync`);
  console.log(`Listening on port: ${PORT}`);
  console.log(`Local URL: http://localhost:${PORT}`);
  console.log(`====================================================`);
});
