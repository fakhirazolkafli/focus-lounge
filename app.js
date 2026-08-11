/**
 * FocusLounge - Ambient Body Doubling Room
 * Core Application Logic with Hybrid Sync (WebSockets + BroadcastChannel Fallback)
 */

// ==========================================================================
// 1. GLOBAL STATE & CONSTANTS
// ==========================================================================
const STATE_KEY = 'focus_lounge_state';
const TAB_ID = Math.random().toString(36).substring(2, 11);
const SYNC_CHANNEL = 'focus_lounge_sync';

// Local app state
const state = {
  user: {
    name: 'Alex',
    color: '#8b5cf6',
    activeTask: '',
    tasks: [],
    stats: {
      focusMinutes: 0,
      tasksCompleted: 0
    }
  },
  timer: {
    duration: 25 * 60, // remaining seconds
    totalDuration: 25 * 60,
    phase: 'focus', // 'focus' | 'break'
    status: 'idle', // 'idle' | 'running' | 'paused'
    endTime: null // timestamp when running timer ends
  },
  localTabRoommates: {}, // Rooms sync'd via BroadcastChannel (local tabs)
  networkRoommates: {},  // Rooms sync'd via WebSocket (network peers)
  chatFeed: [], 
  isRecording: false,
  activeGame: 'flappy' 
};

// Virtual focus buddies configuration
const virtualBuddies = {
  elena: {
    id: 'buddy_elena',
    name: 'Elena',
    color: '#f43f5e',
    status: 'focus',
    activeTask: 'Drafting dashboard layout mockup',
    tasks: ['Design UI sketches', 'Draft dashboard layout', 'Refactor color system', 'Prototype buttons'],
    completedTasksCount: 2,
    timerProgress: 65,
    isBuddy: true,
    speechVoiceIndex: 0
  },
  marcus: {
    id: 'buddy_marcus',
    name: 'Marcus',
    color: '#06b6d4',
    status: 'focus',
    activeTask: 'Reading research papers on focus patterns',
    tasks: ['Search papers', 'Read research papers', 'Highlight key quotes', 'Draft intro summary'],
    completedTasksCount: 1,
    timerProgress: 40,
    isBuddy: true,
    speechVoiceIndex: 1
  },
  yuki: {
    id: 'buddy_yuki',
    name: 'Yuki',
    color: '#10b981',
    status: 'break',
    activeTask: 'Brewing green tea & stretching',
    tasks: ['Code game canvas loop', 'Debug audio pop noise', 'Brew tea'],
    completedTasksCount: 3,
    timerProgress: 10,
    isBuddy: true,
    speechVoiceIndex: 2
  }
};

// Audio Synthesizer states
let audioCtx = null;
let synthRain = null;
let synthCafe = null;
let synthWhite = null;
let synthPink = null;

// IndexedDB database reference
let db = null;

// Timer loop intervals
let timerInterval = null;

// Recording states
let mediaRecorder = null;
let audioChunks = [];
let recordStartTime = 0;
let recordTimerInterval = null;

// Canvas Game details
let canvas = null;
let ctx = null;
let gameLoopId = null;
let flappyGame = null;
let zenGame = null;

// Local Broadcast Sync Channel
const syncChannel = new BroadcastChannel(SYNC_CHANNEL);

// WebSocket Connections
let socket = null;
let isSocketConnected = false;
let wsUrl = 'ws://localhost:3000';
let socketReconnectTimer = null;

// ==========================================================================
// 2. INDEXEDDB SETUP (For storing audio Blobs)
// ==========================================================================
function initDB(callback) {
  const request = indexedDB.open('FocusLoungeAudioDB', 1);

  request.onerror = (e) => console.error('IndexedDB Error:', e);
  
  request.onupgradeneeded = (e) => {
    db = e.target.result;
    if (!db.objectStoreNames.contains('audio_notes')) {
      db.createObjectStore('audio_notes', { keyPath: 'id' });
    }
  };

  request.onsuccess = (e) => {
    db = e.target.result;
    if (callback) callback();
  };
}

function saveAudioBlob(id, blob, callback) {
  if (!db) return;
  const transaction = db.transaction(['audio_notes'], 'readwrite');
  const store = transaction.objectStore('audio_notes');
  const record = { id, blob, timestamp: Date.now() };
  
  const request = store.put(record);
  request.onsuccess = () => {
    if (callback) callback();
  };
  request.onerror = (e) => console.error('Error saving audio blob:', e);
}

function getAudioBlob(id, callback) {
  if (!db) return;
  const transaction = db.transaction(['audio_notes'], 'readonly');
  const store = transaction.objectStore('audio_notes');
  
  const request = store.get(id);
  request.onsuccess = (e) => {
    if (e.target.result && callback) {
      callback(e.target.result.blob);
    }
  };
  request.onerror = (e) => console.error('Error fetching audio blob:', e);
}

// ==========================================================================
// 3. WEBSOCKET CONNECTION MANAGER (Network Sync Layer)
// ==========================================================================
function connectWebSocket() {
  if (socket) {
    socket.close();
  }

  const urlInput = document.getElementById('wsUrlInput');
  wsUrl = urlInput.value.trim() || 'ws://localhost:3000';
  localStorage.setItem('focus_lounge_ws_url', wsUrl);

  const badge = document.getElementById('wsConnectionBadge');
  badge.innerText = 'Connecting... ⏳';
  badge.style.backgroundColor = 'var(--status-idle)';
  
  try {
    socket = new WebSocket(wsUrl);
  } catch (err) {
    console.error('Failed to create WebSocket object:', err);
    setWsOfflineUI();
    return;
  }

  // Socket connected
  socket.onopen = () => {
    isSocketConnected = true;
    badge.innerText = 'Connected 🟢';
    badge.style.backgroundColor = 'var(--status-focus)';
    
    appendSystemFeed('Connected to focus server. Sharing room globally!');
    
    // Cancel any pending reconnect attempts
    if (socketReconnectTimer) {
      clearTimeout(socketReconnectTimer);
      socketReconnectTimer = null;
    }

    // Send Join Room message
    sendSocketMessage({
      type: 'JOIN_ROOM',
      member: {
        name: state.user.name,
        color: state.user.color,
        activeTask: state.user.activeTask,
        timerProgress: getLocalProgress(),
        phase: state.timer.phase,
        status: state.timer.status
      }
    });

    // Start heartbeat pings
    startSocketHeartbeat();
  };

  // Socket message received
  socket.onmessage = (e) => {
    try {
      const data = JSON.parse(e.data);
      handleSocketMessage(data);
    } catch (err) {
      console.error('Error reading socket data:', err);
    }
  };

  // Socket disconnected
  socket.onclose = () => {
    setWsOfflineUI();
  };

  socket.onerror = () => {
    setWsOfflineUI();
  };
}

function setWsOfflineUI() {
  if (isSocketConnected) {
    appendSystemFeed('Lost network connection. Switched to offline local fallback.');
  }
  isSocketConnected = false;
  
  const badge = document.getElementById('wsConnectionBadge');
  badge.innerText = 'Local Mode 🟡';
  badge.style.backgroundColor = 'var(--status-idle)';
  
  // Clear network roommate grid
  state.networkRoommates = {};
  renderRoommatesBoard();
  updateRoomCount();

  // Try reconnecting in 8 seconds
  if (!socketReconnectTimer) {
    socketReconnectTimer = setTimeout(() => {
      socketReconnectTimer = null;
      connectWebSocket();
    }, 8000);
  }
}

function sendSocketMessage(payload) {
  if (isSocketConnected && socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(payload));
  }
}

let heartbeatInterval = null;
function startSocketHeartbeat() {
  if (heartbeatInterval) clearInterval(heartbeatInterval);
  
  heartbeatInterval = setInterval(() => {
    if (isSocketConnected && socket.readyState === WebSocket.OPEN) {
      sendSocketMessage({ type: 'HEARTBEAT' });
    } else {
      clearInterval(heartbeatInterval);
    }
  }, 20000); // ping every 20s
}

function handleSocketMessage(data) {
  switch (data.type) {
    case 'ROOM_STATE':
      // Overwrite network user list
      state.networkRoommates = data.members;
      
      // Sync clock if network has a running timer
      if (data.timer && data.timer.status === 'running') {
        state.timer.duration = data.timer.duration;
        state.timer.totalDuration = data.timer.totalDuration;
        state.timer.phase = data.timer.phase;
        state.timer.status = data.timer.status;
        state.timer.endTime = data.timer.endTime;
        
        syncTimerUI();
        startTimerLogic(false); // run clock locally
      }
      
      // Load last chat items
      if (data.chatHistory && data.chatHistory.length > 0) {
        // Clear templates first
        const feed = document.getElementById('feedContainer');
        feed.innerHTML = '';
        
        data.chatHistory.forEach(item => {
          if (item.type === 'CHAT_MESSAGE') {
            appendChatBubble(item.sender, item.text, item.color, item.socketId === data.socketId);
          } else if (item.type === 'SYSTEM_FEED') {
            appendSystemFeed(item.text);
          }
        });
      }
      
      renderRoommatesBoard();
      updateRoomCount();
      break;

    case 'MEMBER_JOINED':
      state.networkRoommates[data.socketId] = data.member;
      if (data.feedMsg) {
        appendSystemFeed(data.feedMsg.text);
      }
      renderRoommatesBoard();
      updateRoomCount();
      break;

    case 'MEMBER_UPDATED':
      state.networkRoommates[data.socketId] = data.member;
      renderRoommatesBoard();
      break;

    case 'MEMBER_LEFT':
      if (state.networkRoommates[data.socketId]) {
        delete state.networkRoommates[data.socketId];
      }
      if (data.feedMsg) {
        appendSystemFeed(data.feedMsg.text);
      }
      renderRoommatesBoard();
      updateRoomCount();
      break;

    case 'TIMER_STARTED':
      state.timer.endTime = data.endTime;
      state.timer.duration = data.duration;
      state.timer.totalDuration = data.totalDuration;
      state.timer.phase = data.phase;
      state.timer.status = 'running';
      syncTimerUI();
      startTimerLogic(false);
      break;

    case 'TIMER_PAUSED':
      state.timer.status = 'paused';
      state.timer.duration = data.duration;
      if (timerInterval) clearInterval(timerInterval);
      syncTimerUI();
      break;

    case 'TIMER_RESETTED':
      state.timer.status = 'idle';
      state.timer.duration = data.duration;
      state.timer.totalDuration = data.duration;
      if (timerInterval) clearInterval(timerInterval);
      syncTimerUI();
      break;

    case 'CHAT_MESSAGE':
      appendChatBubble(data.sender, data.text, data.color, false);
      break;

    case 'VOICE_NOTE':
      // A binary base64 audio packet was received. Convert back to Blob and cache locally
      const tempId = 'net_voice_' + Date.now();
      
      // System alert
      appendSystemFeed(`🎙️ Received voice note from ${data.sender}.`);
      
      // Decrypt base64 and save to IndexedDB so play button reads it locally
      fetch(data.audioData)
        .then(res => res.blob())
        .then(blob => {
          saveAudioBlob(tempId, blob, () => {
            appendVoiceNoteBubble(data.sender, tempId, data.duration, data.color, false);
          });
        })
        .catch(err => console.error('Failed to unpack base64 audio:', err));
      break;
  }
}

// ==========================================================================
// 4. STORAGE & SYNC ENGINE (BroadcastChannel Fallback Layer)
// ==========================================================================
function loadPersistedState() {
  const saved = localStorage.getItem(STATE_KEY);
  if (saved) {
    try {
      const parsed = JSON.parse(saved);
      state.user.name = parsed.name || 'Alex';
      state.user.color = parsed.color || '#8b5cf6';
      state.user.tasks = parsed.tasks || [];
      state.user.stats = parsed.stats || { focusMinutes: 0, tasksCompleted: 0 };
      
      document.getElementById('usernameInput').value = state.user.name;
      const activeColorBtn = document.querySelector(`.color-dot[data-color="${state.user.color}"]`);
      if (activeColorBtn) {
        document.querySelectorAll('.color-dot').forEach(d => d.classList.remove('active'));
        activeColorBtn.classList.add('active');
      }
      
      const firstActive = state.user.tasks.find(t => !t.completed);
      state.user.activeTask = firstActive ? firstActive.text : '';
    } catch (e) {
      console.error('Failed parsing localStorage state:', e);
    }
  }

  // Load custom websocket address URL cache
  const cachedUrl = localStorage.getItem('focus_lounge_ws_url');
  if (cachedUrl) {
    document.getElementById('wsUrlInput').value = cachedUrl;
    wsUrl = cachedUrl;
  } else if (window.location.protocol.startsWith('http')) {
    // Auto-detect URL from server address
    const wsProto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    wsUrl = `${wsProto}//${window.location.host}`;
    document.getElementById('wsUrlInput').value = wsUrl;
  }
  
  updateLocalProfileUI();
  renderTasks();
}

function persistState() {
  const dataToSave = {
    name: state.user.name,
    color: state.user.color,
    tasks: state.user.tasks,
    stats: state.user.stats
  };
  localStorage.setItem(STATE_KEY, JSON.stringify(dataToSave));
}

function broadcastStateUpdate() {
  const payload = {
    name: state.user.name,
    color: state.user.color,
    activeTask: state.user.activeTask,
    timerProgress: getLocalProgress(),
    phase: state.timer.phase,
    status: state.timer.status,
    lastSeen: Date.now()
  };

  // 1. Send via local BroadcastChannel
  syncChannel.postMessage({
    type: 'MEMBER_UPDATE',
    tabId: TAB_ID,
    member: payload
  });

  // 2. Send via network WebSocket
  sendSocketMessage({
    type: 'MEMBER_UPDATE',
    member: payload
  });
}

function getLocalProgress() {
  if (state.timer.totalDuration === 0) return 0;
  return ((state.timer.totalDuration - state.timer.duration) / state.timer.totalDuration) * 100;
}

function setupMultiTabSync() {
  syncChannel.postMessage({ type: 'JOIN_ROOM', tabId: TAB_ID });
  syncChannel.postMessage({ type: 'SYNC_REQUEST', tabId: TAB_ID });

  syncChannel.onmessage = (e) => {
    const data = e.data;
    
    switch (data.type) {
      case 'SYNC_REQUEST':
        if (state.timer.status === 'running') {
          syncChannel.postMessage({
            type: 'TIMER_STATE_SYNC',
            tabId: TAB_ID,
            timer: state.timer
          });
        }
        broadcastStateUpdate();
        break;

      case 'TIMER_STATE_SYNC':
        if (state.timer.status !== 'running') {
          state.timer.duration = data.timer.duration;
          state.timer.totalDuration = data.timer.totalDuration;
          state.timer.phase = data.timer.phase;
          state.timer.status = data.timer.status;
          state.timer.endTime = data.timer.endTime;
          
          syncTimerUI();
          if (state.timer.status === 'running') {
            startTimerLogic(false);
          }
        }
        break;

      case 'JOIN_ROOM':
        appendSystemFeed(`${data.tabId === TAB_ID ? 'You' : 'A peer tab'} joined the focus room.`);
        broadcastStateUpdate();
        break;

      case 'LEAVE_ROOM':
        if (state.localTabRoommates[data.tabId]) {
          const leaveName = state.localTabRoommates[data.tabId].name;
          delete state.localTabRoommates[data.tabId];
          appendSystemFeed(`${leaveName} left the room.`);
          renderRoommatesBoard();
          updateRoomCount();
        }
        break;

      case 'MEMBER_UPDATE':
        if (data.tabId !== TAB_ID) {
          const isNew = !state.localTabRoommates[data.tabId];
          state.localTabRoommates[data.tabId] = data.member;
          if (isNew) {
            appendSystemFeed(`${data.member.name} is co-working in another tab.`);
          }
          renderRoommatesBoard();
          updateRoomCount();
        }
        break;

      case 'CHAT_MESSAGE':
        if (data.tabId !== TAB_ID && !isSocketConnected) {
          // Fallback chat sync if not routed via WebSocket
          appendChatBubble(data.sender, data.text, data.color, false);
        }
        break;

      case 'VOICE_NOTE':
        if (data.tabId !== TAB_ID && !isSocketConnected) {
          // Fallback audio sync if sharing DB on same machine
          appendVoiceNoteBubble(data.sender, data.id, data.duration, data.color, false);
        }
        break;

      case 'TIMER_START':
        if (data.tabId !== TAB_ID && !isSocketConnected) {
          state.timer.endTime = data.endTime;
          state.timer.duration = data.duration;
          state.timer.totalDuration = data.totalDuration;
          state.timer.phase = data.phase;
          state.timer.status = 'running';
          syncTimerUI();
          startTimerLogic(false);
        }
        break;

      case 'TIMER_PAUSE':
        if (data.tabId !== TAB_ID && !isSocketConnected) {
          state.timer.status = 'paused';
          state.timer.duration = data.duration;
          if (timerInterval) clearInterval(timerInterval);
          syncTimerUI();
        }
        break;

      case 'TIMER_RESET':
        if (data.tabId !== TAB_ID && !isSocketConnected) {
          state.timer.status = 'idle';
          state.timer.duration = data.duration;
          state.timer.totalDuration = data.duration;
          if (timerInterval) clearInterval(timerInterval);
          syncTimerUI();
        }
        break;
    }
  };

  // Unload tab handler
  window.addEventListener('beforeunload', () => {
    syncChannel.postMessage({ type: 'LEAVE_ROOM', tabId: TAB_ID });
  });

  // Local tab roommate cleanup loop
  setInterval(() => {
    let changed = false;
    const now = Date.now();
    for (const id in state.localTabRoommates) {
      if (now - state.localTabRoommates[id].lastSeen > 12000) {
        delete state.localTabRoommates[id];
        changed = true;
      }
    }
    if (changed) {
      renderRoommatesBoard();
      updateRoomCount();
    }
  }, 5000);
}

// ==========================================================================
// 5. WEB AUDIO AMBIENT SOUND SYNTHESIZER
// ==========================================================================
function initAudioEngine() {
  if (audioCtx) return;

  const AudioContextClass = window.AudioContext || window.webkitAudioContext;
  audioCtx = new AudioContextClass();
  
  createWhiteNoiseSynth();
  createPinkNoiseSynth();
  createRainSynth();
  createCafeSynth();
  
  const initBtn = document.getElementById('audioContextInitBtn');
  initBtn.innerText = 'Synth Active';
  initBtn.style.borderColor = 'var(--status-focus)';
  initBtn.style.color = 'var(--status-focus)';
}

function createWhiteNoiseSynth() {
  const bufferSize = 2 * audioCtx.sampleRate;
  const noiseBuffer = audioCtx.createBuffer(1, bufferSize, audioCtx.sampleRate);
  const output = noiseBuffer.getChannelData(0);
  
  for (let i = 0; i < bufferSize; i++) {
    output[i] = Math.random() * 2 - 1;
  }

  const whiteNoiseNode = audioCtx.createBufferSource();
  whiteNoiseNode.buffer = noiseBuffer;
  whiteNoiseNode.loop = true;

  synthWhite = {
    source: whiteNoiseNode,
    gain: audioCtx.createGain()
  };
  
  synthWhite.gain.gain.value = 0;
  synthWhite.source.connect(synthWhite.gain);
  synthWhite.gain.connect(audioCtx.destination);
  synthWhite.source.start(0);
}

function createPinkNoiseSynth() {
  const bufferSize = 2 * audioCtx.sampleRate;
  const noiseBuffer = audioCtx.createBuffer(1, bufferSize, audioCtx.sampleRate);
  const output = noiseBuffer.getChannelData(0);
  
  let b0 = 0, b1 = 0, b2 = 0, b3 = 0, b4 = 0, b5 = 0, b6 = 0;
  
  for (let i = 0; i < bufferSize; i++) {
    const white = Math.random() * 2 - 1;
    b0 = 0.99886 * b0 + white * 0.0555179;
    b1 = 0.99332 * b1 + white * 0.0750759;
    b2 = 0.96900 * b2 + white * 0.1538520;
    b3 = 0.86650 * b3 + white * 0.3104856;
    b4 = 0.55000 * b4 + white * 0.5329522;
    b5 = -0.7616 * b5 - white * 0.0168980;
    
    let pink = b0 + b1 + b2 + b3 + b4 + b5 + b6 + white * 0.5362;
    b6 = white * 0.115926;
    pink *= 0.11;
    output[i] = pink;
  }

  const pinkNoiseNode = audioCtx.createBufferSource();
  pinkNoiseNode.buffer = noiseBuffer;
  pinkNoiseNode.loop = true;

  synthPink = {
    source: pinkNoiseNode,
    gain: audioCtx.createGain()
  };
  
  synthPink.gain.gain.value = 0;
  synthPink.source.connect(synthPink.gain);
  synthPink.gain.connect(audioCtx.destination);
  synthPink.source.start(0);
}

function createRainSynth() {
  const bufferSize = 2 * audioCtx.sampleRate;
  const noiseBuffer = audioCtx.createBuffer(1, bufferSize, audioCtx.sampleRate);
  const output = noiseBuffer.getChannelData(0);
  for (let i = 0; i < bufferSize; i++) {
    output[i] = Math.random() * 2 - 1;
  }

  const source = audioCtx.createBufferSource();
  source.buffer = noiseBuffer;
  source.loop = true;

  const filter = audioCtx.createBiquadFilter();
  filter.type = 'bandpass';
  filter.frequency.value = 900;
  filter.Q.value = 0.8;

  const filterLfo = audioCtx.createOscillator();
  filterLfo.type = 'sine';
  filterLfo.frequency.value = 0.08;

  const filterLfoGain = audioCtx.createGain();
  filterLfoGain.gain.value = 350;

  const gainNode = audioCtx.createGain();
  gainNode.gain.value = 0;

  filterLfo.connect(filterLfoGain);
  filterLfoGain.connect(filter.frequency);

  source.connect(filter);
  filter.connect(gainNode);
  gainNode.connect(audioCtx.destination);

  filterLfo.start(0);
  source.start(0);

  synthRain = {
    source,
    filterLfo,
    gain: gainNode
  };
}

function createCafeSynth() {
  const masterGain = audioCtx.createGain();
  masterGain.gain.value = 0;
  masterGain.connect(audioCtx.destination);

  const bufferSize = 2 * audioCtx.sampleRate;
  const noiseBuffer = audioCtx.createBuffer(1, bufferSize, audioCtx.sampleRate);
  const output = noiseBuffer.getChannelData(0);
  for (let i = 0; i < bufferSize; i++) {
    output[i] = Math.random() * 2 - 1;
  }

  const humSource = audioCtx.createBufferSource();
  humSource.buffer = noiseBuffer;
  humSource.loop = true;

  const lowpass = audioCtx.createBiquadFilter();
  lowpass.type = 'lowpass';
  lowpass.frequency.value = 220;

  const humGain = audioCtx.createGain();
  humGain.gain.value = 0.6;

  humSource.connect(lowpass);
  lowpass.connect(humGain);
  humGain.connect(masterGain);
  humSource.start(0);

  const chatterSource = audioCtx.createBufferSource();
  chatterSource.buffer = noiseBuffer;
  chatterSource.loop = true;

  const chatterFilter = audioCtx.createBiquadFilter();
  chatterFilter.type = 'bandpass';
  chatterFilter.frequency.value = 600;
  chatterFilter.Q.value = 2;

  const chatterGain = audioCtx.createGain();
  chatterGain.gain.value = 0.25;

  const chatterLfo = audioCtx.createOscillator();
  chatterLfo.type = 'sine';
  chatterLfo.frequency.value = 0.2;

  const chatterLfoGain = audioCtx.createGain();
  chatterLfoGain.gain.value = 0.15;

  chatterLfo.connect(chatterLfoGain);
  chatterLfoGain.connect(chatterGain.gain);

  chatterSource.connect(chatterFilter);
  chatterFilter.connect(chatterGain);
  chatterGain.connect(masterGain);
  
  chatterLfo.start(0);
  chatterSource.start(0);

  function triggerCupClink() {
    if (masterGain.gain.value > 0.01) {
      const osc = audioCtx.createOscillator();
      const gain = audioCtx.createGain();
      
      osc.type = 'sine';
      osc.frequency.setValueAtTime(2500 + Math.random() * 1500, audioCtx.currentTime);
      
      gain.gain.setValueAtTime(0.012 * Math.random(), audioCtx.currentTime);
      gain.gain.exponentialRampToValueAtTime(0.00001, audioCtx.currentTime + 0.08);

      osc.connect(gain);
      gain.connect(masterGain);
      
      osc.start(0);
      osc.stop(audioCtx.currentTime + 0.1);
    }
    setTimeout(triggerCupClink, 4000 + Math.random() * 11000);
  }
  triggerCupClink();

  synthCafe = {
    master: masterGain
  };
}

function setSynthVolume(synthName, value) {
  initAudioEngine();
  if (audioCtx.state === 'suspended') {
    audioCtx.resume();
  }

  const gain = value / 100;
  
  if (synthName === 'rain' && synthRain) {
    synthRain.gain.gain.setTargetAtTime(gain * 0.45, audioCtx.currentTime, 0.1);
  } else if (synthName === 'cafe' && synthCafe) {
    synthCafe.master.gain.setTargetAtTime(gain * 0.35, audioCtx.currentTime, 0.1);
  } else if (synthName === 'white' && synthWhite) {
    synthWhite.gain.gain.setTargetAtTime(gain * 0.08, audioCtx.currentTime, 0.1);
  } else if (synthName === 'pink' && synthPink) {
    synthPink.gain.gain.setTargetAtTime(gain * 0.14, audioCtx.currentTime, 0.1);
  }
}

// ==========================================================================
// 6. VOICE NOTE ENGINE & RECORDING (MediaRecorder & TTS Web Speech API)
// ==========================================================================
function startRecording() {
  if (state.isRecording) return;
  
  navigator.mediaDevices.getUserMedia({ audio: true })
    .then(stream => {
      mediaRecorder = new MediaRecorder(stream);
      audioChunks = [];
      
      mediaRecorder.ondataavailable = (e) => {
        if (e.data.size > 0) {
          audioChunks.push(e.data);
        }
      };

      mediaRecorder.onstop = () => {
        const audioBlob = new Blob(audioChunks, { type: 'audio/webm' });
        const recordDuration = Math.round((Date.now() - recordStartTime) / 1000);
        
        stream.getTracks().forEach(track => track.stop());
        
        if (recordDuration < 1) {
          appendSystemFeed("Recording too short!");
          return;
        }

        const voiceNoteId = 'voice_' + Date.now();
        
        // 1. Save locally in IndexedDB
        saveAudioBlob(voiceNoteId, audioBlob, () => {
          appendVoiceNoteBubble('You', voiceNoteId, recordDuration, state.user.color, true);
          
          // 2. Broadcast via Local tabs (BroadcastChannel)
          syncChannel.postMessage({
            type: 'VOICE_NOTE',
            tabId: TAB_ID,
            id: voiceNoteId,
            duration: recordDuration,
            sender: state.user.name,
            color: state.user.color
          });
        });

        // 3. If connected to network, convert to Base64 data and send via WebSocket
        if (isSocketConnected) {
          const reader = new FileReader();
          reader.readAsDataURL(audioBlob);
          reader.onloadend = () => {
            const base64Audio = reader.result;
            sendSocketMessage({
              type: 'VOICE_NOTE',
              sender: state.user.name,
              color: state.user.color,
              audioData: base64Audio,
              duration: recordDuration
            });
          };
        }
      };

      mediaRecorder.start();
      state.isRecording = true;
      recordStartTime = Date.now();
      
      document.getElementById('micBtn').classList.add('recording');
      const recOverlay = document.getElementById('recordingOverlay');
      recOverlay.classList.remove('hidden');
      
      let seconds = 0;
      document.getElementById('recordingTimerText').innerText = `Recording 0:00`;
      recordTimerInterval = setInterval(() => {
        seconds++;
        document.getElementById('recordingTimerText').innerText = `Recording 0:${seconds < 10 ? '0' : ''}${seconds}`;
        if (seconds >= 10) {
          stopRecording();
        }
      }, 1000);
    })
    .catch(err => {
      console.error('Failed to access microphone:', err);
      appendSystemFeed('Mic inaccessible. Check browser security settings.');
    });
}

function stopRecording() {
  if (!state.isRecording) return;
  
  if (mediaRecorder && mediaRecorder.state !== 'inactive') {
    mediaRecorder.stop();
  }
  
  state.isRecording = false;
  document.getElementById('micBtn').classList.remove('recording');
  document.getElementById('recordingOverlay').classList.add('hidden');
  
  if (recordTimerInterval) {
    clearInterval(recordTimerInterval);
  }
}

function playBuddyVoiceTTS(text, buddyName) {
  if (!('speechSynthesis' in window)) return;
  
  window.speechSynthesis.cancel();
  const utterance = new SpeechSynthesisUtterance(text);
  const voices = window.speechSynthesis.getVoices();
  
  if (buddyName === 'Elena') {
    utterance.pitch = 1.35;
    utterance.rate = 1.05;
    const femaleVoice = voices.find(v => v.name.includes('Google US English') || v.name.includes('Female') || v.name.includes('Zira'));
    if (femaleVoice) utterance.voice = femaleVoice;
  } else if (buddyName === 'Marcus') {
    utterance.pitch = 0.85;
    utterance.rate = 0.95;
    const maleVoice = voices.find(v => v.name.includes('David') || v.name.includes('Male') || v.name.includes('Google UK English Male'));
    if (maleVoice) utterance.voice = maleVoice;
  } else if (buddyName === 'Yuki') {
    utterance.pitch = 1.05;
    utterance.rate = 1.15;
    const yukiVoice = voices.find(v => v.name.includes('Google') || v.name.includes('Hazel') || v.name.includes('Natural'));
    if (yukiVoice) utterance.voice = yukiVoice;
  }

  window.speechSynthesis.speak(utterance);
}

if ('speechSynthesis' in window) {
  window.speechSynthesis.getVoices();
  window.speechSynthesis.onvoiceschanged = () => window.speechSynthesis.getVoices();
}

// ==========================================================================
// 7. CHAT FEED & MESSAGE HANDLING
// ==========================================================================
function appendSystemFeed(text) {
  const feed = document.getElementById('feedContainer');
  const msg = document.createElement('div');
  msg.className = 'system-message';
  msg.innerText = text;
  feed.appendChild(msg);
  feed.scrollTop = feed.scrollHeight;
}

function appendChatBubble(sender, text, color, isSelf) {
  const feed = document.getElementById('feedContainer');
  const msgCard = document.createElement('div');
  msgCard.className = `chat-message ${isSelf ? 'self' : 'buddy'}`;
  
  msgCard.innerHTML = `
    <div class="message-sender" style="color: ${color};">${sender}</div>
    <div class="message-bubble">${text}</div>
  `;
  
  feed.appendChild(msgCard);
  feed.scrollTop = feed.scrollHeight;
}

function appendVoiceNoteBubble(sender, audioId, duration, color, isSelf) {
  const feed = document.getElementById('feedContainer');
  const msgCard = document.createElement('div');
  msgCard.className = `chat-message ${isSelf ? 'self' : 'buddy'}`;
  
  let waveLines = '';
  for (let i = 0; i < 12; i++) {
    waveLines += `<span class="voice-bar" style="height: ${20 + Math.random() * 80}%;"></span>`;
  }

  msgCard.innerHTML = `
    <div class="message-sender" style="color: ${color};">${sender}</div>
    <div class="message-bubble">
      <div class="voice-note-player" data-audio-id="${audioId}">
        <button class="play-note-btn" aria-label="Play Voice Note">▶</button>
        <div class="voice-wave-visual">
          ${waveLines}
        </div>
        <span class="voice-duration">0:${duration < 10 ? '0' : ''}${duration}</span>
      </div>
    </div>
  `;
  
  feed.appendChild(msgCard);
  feed.scrollTop = feed.scrollHeight;

  const playBtn = msgCard.querySelector('.play-note-btn');
  playBtn.addEventListener('click', () => {
    if (audioId.startsWith('buddy_')) {
      const rawText = audioId.replace('buddy_', '');
      playBuddyVoiceTTS(rawText, sender);
      playAudioVisualEffect(msgCard, duration);
    } else {
      getAudioBlob(audioId, (blob) => {
        const audioUrl = URL.createObjectURL(blob);
        const player = new Audio(audioUrl);
        
        player.onplay = () => playAudioVisualEffect(msgCard, duration);
        player.onended = () => resetAudioVisualEffect(msgCard);
        player.onerror = () => appendSystemFeed('Failed to play audio note.');
        
        player.play();
      });
    }
  });
}

function playAudioVisualEffect(msgCard, duration) {
  const playBtn = msgCard.querySelector('.play-note-btn');
  const voiceBars = msgCard.querySelectorAll('.voice-bar');
  
  playBtn.innerText = '⏸';
  voiceBars.forEach(bar => bar.classList.add('active'));
  
  setTimeout(() => {
    resetAudioVisualEffect(msgCard);
  }, duration * 1000 + 300);
}

function resetAudioVisualEffect(msgCard) {
  const playBtn = msgCard.querySelector('.play-note-btn');
  if (playBtn) {
    playBtn.innerText = '▶';
  }
  const voiceBars = msgCard.querySelectorAll('.voice-bar');
  voiceBars.forEach(bar => bar.classList.remove('active'));
}

function sendChatMessage() {
  const chatInput = document.getElementById('chatInput');
  const text = chatInput.value.trim();
  if (!text) return;
  
  // 1. Add locally
  appendChatBubble('You', text, state.user.color, true);
  
  // 2. Broadcast via BroadcastChannel
  syncChannel.postMessage({
    type: 'CHAT_MESSAGE',
    tabId: TAB_ID,
    text: text,
    sender: state.user.name,
    color: state.user.color
  });

  // 3. Broadcast via WebSockets
  sendSocketMessage({
    type: 'CHAT_MESSAGE',
    text: text,
    sender: state.user.name,
    color: state.user.color
  });
  
  chatInput.value = '';

  setTimeout(() => {
    handleBuddyInteractions(text);
  }, 1000 + Math.random() * 2000);
}

function handleBuddyInteractions(userText) {
  const textLower = userText.toLowerCase();
  let buddyKey = '';
  let reply = '';
  
  if (textLower.includes('break') || textLower.includes('tired')) {
    buddyKey = 'yuki';
    reply = "I'm stretching too! Grab some water. Want to play a quick round of Focus Flappy?";
  } else if (textLower.includes('stuck') || textLower.includes('hard') || textLower.includes('focus')) {
    buddyKey = 'marcus';
    reply = "Take deep breath! Try breaking your task into tiny pieces. I'm focusing next to you!";
  } else if (textLower.includes('hello') || textLower.includes('hey') || textLower.includes('hi')) {
    buddyKey = 'elena';
    reply = `Hey! Welcome to the lounge. What's your focus goal for this session?`;
  } else if (Math.random() < 0.2) {
    const buddies = ['elena', 'marcus', 'yuki'];
    buddyKey = buddies[Math.floor(Math.random() * buddies.length)];
    const messages = [
      "Let's crush this session! 🎯",
      "You've got this, focus on one line at a time.",
      "Cozy ambient vibes here. Happy to work alongside you.",
      "Just finished one of my tasks! Feels so good. Keep it up!"
    ];
    reply = messages[Math.floor(Math.random() * messages.length)];
  }

  if (buddyKey && reply) {
    const buddy = virtualBuddies[buddyKey];
    appendChatBubble(buddy.name, reply, buddy.color, false);
  }
}

// ==========================================================================
// 8. ROOM OCCUPANTS BOARD RENDER
// ==========================================================================
function updateRoommatesBoard() {
  const grid = document.getElementById('roommatesGrid');
  grid.innerHTML = '';
  
  // 1. Add other sync'd tabs
  for (const id in state.localTabRoommates) {
    const tabUser = state.localTabRoommates[id];
    grid.appendChild(createOccupantCard(tabUser, false, 'Tab User'));
  }
  
  // 2. Add network sync'd users
  for (const id in state.networkRoommates) {
    const netUser = state.networkRoommates[id];
    grid.appendChild(createOccupantCard(netUser, false, 'Network Peer'));
  }
  
  // 3. Add virtual buddies
  for (const id in virtualBuddies) {
    grid.appendChild(createOccupantCard(virtualBuddies[id], true, 'AI Buddy'));
  }
}

function createOccupantCard(occupant, isBuddy, label) {
  const card = document.createElement('div');
  card.className = 'buddy-card';
  
  const statusStr = occupant.status || (occupant.phase === 'break' ? 'break' : 'focus');
  let statusEmoji = '🎯';
  let statusClass = 'status-focus';
  
  if (statusStr === 'break') {
    statusEmoji = '☕';
    statusClass = 'status-break';
  } else if (statusStr === 'idle') {
    statusEmoji = '💤';
    statusClass = 'status-idle';
  }

  const initial = occupant.name ? occupant.name.charAt(0) : '?';
  const progress = occupant.timerProgress || 0;
  
  card.innerHTML = `
    <div class="buddy-top">
      <div class="buddy-avatar-group">
        <div class="buddy-avatar" style="background-color: ${occupant.color || 'var(--accent-color)'};">
          ${initial}
          <div class="buddy-avatar-dot ${statusClass}"></div>
        </div>
        <div>
          <div class="buddy-name" title="${occupant.name}">${occupant.name}</div>
          <span class="buddy-badge">${label}</span>
        </div>
      </div>
      <div>${statusEmoji}</div>
    </div>
    <div class="buddy-middle">
      <div class="buddy-task-label">Working On</div>
      <div class="buddy-task" title="${occupant.activeTask || 'Idling'}">${occupant.activeTask || 'Idling'}</div>
    </div>
    <div class="buddy-timer-progress">
      <div class="buddy-timer-bar" style="width: ${progress}%; background-color: ${occupant.color || 'var(--accent-color)'};"></div>
    </div>
  `;
  
  return card;
}

function runBuddySimulation() {
  const buddyKeys = ['elena', 'marcus', 'yuki'];
  const randomBuddy = virtualBuddies[buddyKeys[Math.floor(Math.random() * buddyKeys.length)]];
  
  const randVal = Math.random();
  
  if (randVal < 0.3) {
    randomBuddy.timerProgress = (randomBuddy.timerProgress + 5) % 100;
    if (randomBuddy.timerProgress === 0) {
      randomBuddy.status = randomBuddy.status === 'focus' ? 'break' : 'focus';
      if (randomBuddy.status === 'break') {
        randomBuddy.activeTask = 'Coffee break & stretching';
        appendSystemFeed(`${randomBuddy.name} finished a focus session and started a break.`);
      } else {
        const nextTask = randomBuddy.tasks[Math.floor(Math.random() * randomBuddy.tasks.length)];
        randomBuddy.activeTask = nextTask;
        appendSystemFeed(`${randomBuddy.name} started a new focus session.`);
      }
    }
  } else if (randVal < 0.5) {
    if (randomBuddy.status === 'focus') {
      const finished = randomBuddy.activeTask;
      randomBuddy.completedTasksCount++;
      
      const nextTask = randomBuddy.tasks[Math.floor(Math.random() * randomBuddy.tasks.length)];
      randomBuddy.activeTask = nextTask;
      
      appendSystemFeed(`🎉 ${randomBuddy.name} completed task: "${finished}"`);
      
      setTimeout(() => {
        const cheers = ['Done!', 'Checked that off!', 'Making progress!', 'Boom! Another task down.'];
        const text = cheers[Math.floor(Math.random() * cheers.length)] + ` Now starting on: "${nextTask}"`;
        appendChatBubble(randomBuddy.name, text, randomBuddy.color, false);
      }, 1200);
    }
  } else if (randVal < 0.65) {
    const audioPhrases = {
      elena: [
        "Hey everyone, just refining the color variables. Staying focused!",
        "Just wrapped up the grid structure. Starting the buttons now.",
        "Remember to drink some water! We're doing great."
      ],
      marcus: [
        "Finished drafting the research outline. Moving to writing now.",
        "Focusing is easier when I know you all are here. Thanks, room!",
        "Stuck on this paragraph, but pushing through. Ten minutes left."
      ],
      yuki: [
        "Bugs resolved. The canvas loop is running smoothly now.",
        "Starting on my green tea break. Happy to co work with you guys.",
        "Just checked off a huge task! Sending focus vibes to everyone."
      ]
    };

    const phrases = audioPhrases[randomBuddy.name.toLowerCase()];
    const textNote = phrases[Math.floor(Math.random() * phrases.length)];
    const duration = Math.round(textNote.length / 10);
    
    const customKey = 'buddy_' + textNote;
    appendVoiceNoteBubble(randomBuddy.name, customKey, duration, randomBuddy.color, false);
  }

  renderRoommatesBoard();
}

setInterval(runBuddySimulation, 12000);

function updateRoomCount() {
  const syncCount = Object.keys(state.localTabRoommates).length + 1;
  const netCount = Object.keys(state.networkRoommates).length;
  const totalSync = syncCount + netCount;
  const buddiesCount = Object.keys(virtualBuddies).length;
  const total = totalSync + buddiesCount;
  
  document.getElementById('activeCount').innerText = `${totalSync} User${totalSync > 1 ? 's' : ''} (${total} total in room)`;
}

// ==========================================================================
// 9. FOCUS TIMER CLOCK ENGINE
// ==========================================================================
function updateTimerText() {
  const mins = Math.floor(state.timer.duration / 60);
  const secs = state.timer.duration % 60;
  document.getElementById('timerTime').innerText = `${mins}:${secs < 10 ? '0' : ''}${secs}`;
  
  const circle = document.getElementById('timerProgress');
  const dasharray = 597;
  const progressRatio = state.timer.duration / state.timer.totalDuration;
  circle.style.strokeDashoffset = dasharray * (1 - progressRatio);
}

function syncTimerUI() {
  updateTimerText();
  
  const playIcon = document.getElementById('playIcon');
  const pauseIcon = document.getElementById('pauseIcon');
  const modeFocus = document.getElementById('modeFocus');
  const modeBreak = document.getElementById('modeBreak');
  
  if (state.timer.status === 'running') {
    playIcon.classList.add('hidden');
    pauseIcon.classList.remove('hidden');
    document.getElementById('timerStatusLabel').innerText = state.timer.phase.toUpperCase() + ' ACTIVE';
  } else {
    playIcon.classList.remove('hidden');
    pauseIcon.classList.add('hidden');
    document.getElementById('timerStatusLabel').innerText = state.timer.status.toUpperCase();
  }

  if (state.timer.phase === 'focus') {
    modeFocus.classList.add('active');
    modeBreak.classList.remove('active');
    document.body.className = document.body.className.replace('on-break', '').trim();
  } else {
    modeFocus.classList.remove('active');
    modeBreak.classList.add('active');
    if (!document.body.classList.contains('on-break')) {
      document.body.classList.add('on-break');
    }
  }
}

function startTimerLogic(shouldBroadcast = true) {
  if (timerInterval) clearInterval(timerInterval);
  
  state.timer.status = 'running';
  
  if (!state.timer.endTime) {
    state.timer.endTime = Date.now() + (state.timer.duration * 1000);
  }

  timerInterval = setInterval(() => {
    const remainingMs = state.timer.endTime - Date.now();
    state.timer.duration = Math.max(0, Math.ceil(remainingMs / 1000));
    
    broadcastStateUpdate();
    
    if (state.timer.duration <= 0) {
      clearInterval(timerInterval);
      triggerTimerCompletion();
    }
    
    updateTimerText();
  }, 250);

  if (shouldBroadcast) {
    // 1. Broadcast locally
    syncChannel.postMessage({
      type: 'TIMER_START',
      tabId: TAB_ID,
      endTime: state.timer.endTime,
      duration: state.timer.duration,
      totalDuration: state.timer.totalDuration,
      phase: state.timer.phase
    });

    // 2. Broadcast via WebSocket
    sendSocketMessage({
      type: 'TIMER_START',
      endTime: state.timer.endTime,
      duration: state.timer.duration,
      totalDuration: state.timer.totalDuration,
      phase: state.timer.phase
    });
  }
  
  syncTimerUI();
}

function pauseTimerLogic(shouldBroadcast = true) {
  if (timerInterval) clearInterval(timerInterval);
  
  state.timer.status = 'paused';
  state.timer.endTime = null;
  
  if (shouldBroadcast) {
    // 1. Local
    syncChannel.postMessage({
      type: 'TIMER_PAUSE',
      tabId: TAB_ID,
      duration: state.timer.duration
    });

    // 2. WebSockets
    sendSocketMessage({
      type: 'TIMER_PAUSE',
      duration: state.timer.duration
    });
  }
  
  syncTimerUI();
  broadcastStateUpdate();
}

function resetTimerLogic(shouldBroadcast = true) {
  if (timerInterval) clearInterval(timerInterval);
  
  state.timer.status = 'idle';
  state.timer.endTime = null;
  state.timer.duration = state.timer.totalDuration;
  
  if (shouldBroadcast) {
    // 1. Local
    syncChannel.postMessage({
      type: 'TIMER_RESET',
      tabId: TAB_ID,
      duration: state.timer.duration
    });

    // 2. WebSockets
    sendSocketMessage({
      type: 'TIMER_RESET',
      duration: state.timer.duration
    });
  }
  
  syncTimerUI();
  broadcastStateUpdate();
}

function toggleTimerMode(newMode) {
  state.timer.phase = newMode;
  const mins = newMode === 'focus' ? 25 : 5;
  
  document.querySelectorAll('.preset-btn').forEach(btn => {
    if (parseInt(btn.getAttribute('data-time')) === mins) {
      btn.classList.add('active');
    } else {
      btn.classList.remove('active');
    }
  });

  state.timer.totalDuration = mins * 60;
  state.timer.duration = mins * 60;
  state.timer.endTime = null;
  
  resetTimerLogic();
}

function triggerTimerCompletion() {
  state.timer.status = 'idle';
  state.timer.endTime = null;
  
  playBeepNotification();
  
  if (state.timer.phase === 'focus') {
    state.user.stats.focusMinutes += Math.round(state.timer.totalDuration / 60);
    persistState();
    updateLocalStatsUI();
    
    appendSystemFeed("🎉 Focus period complete! Time to open the Break Zone.");
    
    state.timer.phase = 'break';
    state.timer.totalDuration = 5 * 60;
    state.timer.duration = 5 * 60;
    
    openBreakModal();
  } else {
    appendSystemFeed("☕ Break period complete. Ready to lock back in?");
    state.timer.phase = 'focus';
    state.timer.totalDuration = 25 * 60;
    state.timer.duration = 25 * 60;
  }
  
  syncTimerUI();
  broadcastStateUpdate();
}

function playBeepNotification() {
  if (!audioCtx) initAudioEngine();
  if (audioCtx.state === 'suspended') audioCtx.resume();
  
  const osc = audioCtx.createOscillator();
  const gain = audioCtx.createGain();
  
  osc.type = 'triangle';
  osc.frequency.setValueAtTime(587.33, audioCtx.currentTime); // D5 chord
  osc.frequency.setValueAtTime(880, audioCtx.currentTime + 0.15); // A5 chord
  
  gain.gain.setValueAtTime(0.08, audioCtx.currentTime);
  gain.gain.exponentialRampToValueAtTime(0.00001, audioCtx.currentTime + 0.4);
  
  osc.connect(gain);
  gain.connect(audioCtx.destination);
  osc.start();
  osc.stop(audioCtx.currentTime + 0.45);
}

// ==========================================================================
// 10. BREAK ZONE MINI-GAMES ENGINE (Focus Flappy & Zen Garden clicker)
// ==========================================================================
function openBreakModal() {
  document.getElementById('breakModal').classList.remove('hidden');
  initGameCanvas();
}

function closeBreakModal() {
  document.getElementById('breakModal').classList.add('hidden');
  stopGameLoop();
}

function initGameCanvas() {
  canvas = document.getElementById('gameCanvas');
  ctx = canvas.getContext('2d');
  canvas.width = 600;
  canvas.height = 400;
  startGameLoop();
}

function switchGame(gameName) {
  state.activeGame = gameName;
  document.querySelectorAll('.game-tab').forEach(btn => {
    if (btn.getAttribute('data-game') === gameName) {
      btn.classList.add('active');
    } else {
      btn.classList.remove('active');
    }
  });

  const desc = document.getElementById('gameDescription');
  if (gameName === 'flappy') {
    desc.innerHTML = `
      <h4>Focus Flappy Instructions</h4>
      <p>Use **Spacebar** or **Click/Tap** the screen to flap upwards. Keep the coffee cup floating and dodge incoming distraction barriers (Phone, Email, Social Media icons).</p>
    `;
    document.getElementById('gameOverlayTitle').innerText = 'Press Space or Tap to Play';
    document.getElementById('gameOverlaySubtitle').innerText = 'Dodge distractions (Phone, Mail, Media) and keep focusing!';
  } else {
    desc.innerHTML = `
      <h4>Zen Grow Instructions</h4>
      <p>Click anywhere on the soil canvas area to water and grow your custom digital bonsai tree. Each tap adds beautiful sub-branches, flowers, and leaves. Watch it grow and relax!</p>
    `;
    document.getElementById('gameOverlayTitle').innerText = 'Welcome to Zen Garden';
    document.getElementById('gameOverlaySubtitle').innerText = 'Click the canvas to plant seed and grow your tranquil tree.';
  }

  document.getElementById('gameOverlay').classList.remove('hidden');
  stopGameLoop();
  initGameCanvas();
}

function startGameLoop() {
  stopGameLoop();
  
  if (state.activeGame === 'flappy') {
    flappyGame = {
      cupY: 180,
      cupX: 100,
      gravity: 0.35,
      velocity: 0,
      jump: -6.5,
      score: 0,
      pipes: [],
      pipeSpeed: 2.2,
      pipeGap: 120,
      running: false,
      dead: false
    };
    
    const cachedHS = localStorage.getItem('flappy_high_score') || 0;
    document.getElementById('highScore').innerText = cachedHS;
    document.getElementById('currentScore').innerText = 0;
    renderFlappyFrame();
  } else {
    const cachedHS = localStorage.getItem('zen_clicks') || 0;
    document.getElementById('highScore').innerText = cachedHS;
    document.getElementById('currentScore').innerText = 0;

    zenGame = {
      clicks: 0,
      seeds: [],
      treeBranches: [],
      trunkX: 300,
      trunkY: 380,
      growing: false,
      maxDepth: 7,
      growthSteps: []
    };
    renderZenFrame();
  }
}

function stopGameLoop() {
  if (gameLoopId) {
    cancelAnimationFrame(gameLoopId);
    gameLoopId = null;
  }
}

// --- FOCUS FLAPPY ---
function runFlappyGameLoop() {
  if (!flappyGame.running || flappyGame.dead) return;

  flappyGame.velocity += flappyGame.gravity;
  flappyGame.cupY += flappyGame.velocity;
  
  if (flappyGame.cupY > 375) {
    flappyGame.cupY = 375;
    triggerFlappyDeath();
  }
  if (flappyGame.cupY < 15) {
    flappyGame.cupY = 15;
    flappyGame.velocity = 0;
  }

  if (flappyGame.pipes.length === 0 || flappyGame.pipes[flappyGame.pipes.length - 1].x < 420) {
    const pipeY = 60 + Math.random() * 200;
    const distractions = ['📱 Phone', '📧 Email', '🎵 Media', '🎮 Games', '🔔 Notif', '💬 Chat'];
    const label = distractions[Math.floor(Math.random() * distractions.length)];
    
    flappyGame.pipes.push({
      x: 620,
      y: pipeY,
      width: 65,
      label,
      passed: false
    });
  }

  flappyGame.pipes.forEach(pipe => {
    pipe.x -= flappyGame.pipeSpeed;
    
    if (!pipe.passed && pipe.x + pipe.width < flappyGame.cupX) {
      pipe.passed = true;
      flappyGame.score++;
      document.getElementById('currentScore').innerText = flappyGame.score;
      if (flappyGame.score % 5 === 0) {
        flappyGame.pipeSpeed += 0.3;
      }
    }
    
    const pipeTopRect = { x: pipe.x, y: 0, w: pipe.width, h: pipe.y };
    const pipeBottomRect = { x: pipe.x, y: pipe.y + flappyGame.pipeGap, w: pipe.width, h: 400 - (pipe.y + flappyGame.pipeGap) };
    const cupRadius = 15;
    
    if (circleRectCollide(flappyGame.cupX, flappyGame.cupY, cupRadius, pipeTopRect) || 
        circleRectCollide(flappyGame.cupX, flappyGame.cupY, cupRadius, pipeBottomRect)) {
      triggerFlappyDeath();
    }
  });

  flappyGame.pipes = flappyGame.pipes.filter(p => p.x > -80);
  renderFlappyFrame();
  
  gameLoopId = requestAnimationFrame(runFlappyGameLoop);
}

function renderFlappyFrame() {
  ctx.fillStyle = '#0f172a';
  ctx.fillRect(0, 0, canvas.width, canvas.height);
  
  ctx.strokeStyle = 'rgba(255,255,255,0.03)';
  ctx.lineWidth = 1;
  for (let x = 0; x < canvas.width; x += 30) {
    ctx.beginPath();
    ctx.moveTo(x, 0);
    ctx.lineTo(x, canvas.height);
    ctx.stroke();
  }
  for (let y = 0; y < canvas.height; y += 30) {
    ctx.beginPath();
    ctx.moveTo(0, y);
    ctx.lineTo(canvas.width, y);
    ctx.stroke();
  }

  flappyGame.pipes.forEach(pipe => {
    const gradTop = ctx.createLinearGradient(pipe.x, 0, pipe.x + pipe.width, pipe.y);
    gradTop.addColorStop(0, '#ef4444');
    gradTop.addColorStop(1, '#f43f5e');
    ctx.fillStyle = gradTop;
    ctx.fillRect(pipe.x, 0, pipe.width, pipe.y);
    
    const gradBottom = ctx.createLinearGradient(pipe.x, pipe.y + flappyGame.pipeGap, pipe.x + pipe.width, canvas.height);
    gradBottom.addColorStop(0, '#f43f5e');
    gradBottom.addColorStop(1, '#be123c');
    ctx.fillStyle = gradBottom;
    ctx.fillRect(pipe.x, pipe.y + flappyGame.pipeGap, pipe.width, canvas.height - (pipe.y + flappyGame.pipeGap));
    
    ctx.fillStyle = '#fda4af';
    ctx.fillRect(pipe.x - 2, pipe.y - 10, pipe.width + 4, 10);
    ctx.fillRect(pipe.x - 2, pipe.y + flappyGame.pipeGap, pipe.width + 4, 10);
    
    ctx.fillStyle = '#ffffff';
    ctx.font = 'bold 11px ' + varFont();
    ctx.fillText(pipe.label, pipe.x + 8, pipe.y - 20);
    ctx.fillText('DISTRACT', pipe.x + 6, pipe.y + flappyGame.pipeGap + 30);
  });

  ctx.save();
  ctx.translate(flappyGame.cupX, flappyGame.cupY);
  
  const angle = Math.min(Math.max(flappyGame.velocity * 0.08, -0.6), 0.6);
  ctx.rotate(angle);
  
  ctx.fillStyle = 'var(--accent-color)';
  ctx.beginPath();
  ctx.arc(0, 0, 15, 0, Math.PI, false);
  ctx.lineTo(-15, -10);
  ctx.lineTo(15, -10);
  ctx.closePath();
  ctx.fill();
  
  ctx.fillStyle = '#ffffff';
  ctx.fillRect(-16, -12, 32, 3);
  
  ctx.strokeStyle = 'var(--accent-color)';
  ctx.lineWidth = 3;
  ctx.beginPath();
  ctx.arc(14, -4, 6, -Math.PI/2, Math.PI/2, false);
  ctx.stroke();

  if (flappyGame.running && !flappyGame.dead) {
    ctx.strokeStyle = 'rgba(255,255,255,0.4)';
    ctx.lineWidth = 1.5;
    const waveOffset = Math.sin(Date.now() / 100) * 2;
    ctx.beginPath();
    ctx.moveTo(-5, -16);
    ctx.quadraticCurveTo(-8 + waveOffset, -22, -4, -28);
    ctx.moveTo(5, -16);
    ctx.quadraticCurveTo(2 + waveOffset, -22, 6, -28);
    ctx.stroke();
  }
  ctx.restore();
}

function handleFlappyInteraction() {
  if (!flappyGame) return;
  if (!flappyGame.running && !flappyGame.dead) {
    flappyGame.running = true;
    document.getElementById('gameOverlay').classList.add('hidden');
    runFlappyGameLoop();
  }
  
  if (flappyGame.running && !flappyGame.dead) {
    flappyGame.velocity = flappyGame.jump;
    playGameTone(330, 0.04);
  }
  
  if (flappyGame.dead) {
    startGameLoop();
    flappyGame.running = true;
    document.getElementById('gameOverlay').classList.add('hidden');
    runFlappyGameLoop();
  }
}

function triggerFlappyDeath() {
  flappyGame.dead = true;
  stopGameLoop();
  playGameTone(180, 0.2);
  
  const cachedHS = parseInt(localStorage.getItem('flappy_high_score') || 0);
  if (flappyGame.score > cachedHS) {
    localStorage.setItem('flappy_high_score', flappyGame.score);
    document.getElementById('highScore').innerText = flappyGame.score;
    appendSystemFeed(`🏆 New high score of ${flappyGame.score} in Focus Flappy!`);
    
    // Broadcast check-in message
    const txt = `Just scored a new High Score of ${flappyGame.score} on Focus Flappy! 🐦🎮`;
    syncChannel.postMessage({ type: 'CHAT_MESSAGE', tabId: TAB_ID, text: txt, sender: state.user.name, color: state.user.color });
    sendSocketMessage({ type: 'CHAT_MESSAGE', text: txt, sender: state.user.name, color: state.user.color });
  }

  document.getElementById('gameOverlayTitle').innerText = 'Game Over!';
  document.getElementById('gameOverlaySubtitle').innerText = `Your score was ${flappyGame.score}. Click Start Game to try again.`;
  document.getElementById('gameOverlay').classList.remove('hidden');
}

function circleRectCollide(cx, cy, r, rect) {
  const closestX = Math.max(rect.x, Math.min(cx, rect.x + rect.w));
  const closestY = Math.max(rect.y, Math.min(cy, rect.y + rect.h));
  
  const distX = cx - closestX;
  const distY = cy - closestY;
  
  return (distX * distX + distY * distY) < (r * r);
}

// --- ZEN GROW ---
function renderZenFrame() {
  ctx.fillStyle = '#0b0f19';
  ctx.fillRect(0, 0, canvas.width, canvas.height);
  
  ctx.fillStyle = '#1e1b18';
  ctx.beginPath();
  ctx.moveTo(180, 380);
  ctx.lineTo(420, 380);
  ctx.lineTo(390, 400);
  ctx.lineTo(210, 400);
  ctx.closePath();
  ctx.fill();

  ctx.fillStyle = '#3f3f46';
  ctx.fillRect(174, 376, 252, 4);

  ctx.fillStyle = '#8b5cf6';
  ctx.beginPath();
  ctx.arc(300, 376, 5, 0, Math.PI * 2);
  ctx.fill();

  if (zenGame.clicks === 0) {
    ctx.fillStyle = '#94a3b8';
    ctx.font = '14px ' + varFont();
    ctx.textAlign = 'center';
    ctx.fillText('🌱 Click anywhere on the soil area to grow your Bonsai Tree', 300, 200);
  }

  drawZenTree(zenGame.trunkX, zenGame.trunkY, -Math.PI / 2, Math.min(zenGame.clicks, 45) * 1.6, 7);
  drawZenIndicators();
}

function handleZenInteraction(e) {
  if (!zenGame) return;
  
  zenGame.clicks++;
  document.getElementById('currentScore').innerText = zenGame.clicks;
  
  const pitch = 300 + (zenGame.clicks * 15);
  playGameTone(pitch, 0.08);

  const rect = canvas.getBoundingClientRect();
  const clickX = e.clientX - rect.left;
  const clickY = e.clientY - rect.top;
  
  const labelWords = ['+1 Focus Leaf 🍃', '+1 Peace 🌸', 'Sprouting... 🌱', 'Growing ✨', 'Zen Master 🧘'];
  const word = labelWords[Math.floor(Math.random() * labelWords.length)];
  
  zenGame.seeds.push({
    x: clickX,
    y: clickY,
    text: word,
    alpha: 1.0,
    life: 30
  });

  const cachedHS = parseInt(localStorage.getItem('zen_clicks') || 0);
  if (zenGame.clicks > cachedHS) {
    localStorage.setItem('zen_clicks', zenGame.clicks);
    document.getElementById('highScore').innerText = zenGame.clicks;
  }

  renderZenFrame();
  if (!gameLoopId) {
    runZenGrowthAnimator();
  }
}

function drawZenTree(startX, startY, angle, length, depth) {
  if (depth === 0 || length < 4) return;
  
  const endX = startX + Math.cos(angle) * length;
  const endY = startY + Math.sin(angle) * length;
  
  ctx.strokeStyle = `hsl(28, 48%, ${15 + depth * 3}%)`;
  ctx.lineWidth = depth * 1.5;
  ctx.beginPath();
  ctx.moveTo(startX, startY);
  ctx.lineTo(endX, endY);
  ctx.stroke();
  
  if (depth <= 3) {
    const leafGrad = ctx.createRadialGradient(endX, endY, 0, endX, endY, 8);
    if (depth % 2 === 0) {
      leafGrad.addColorStop(0, '#f43f5e');
      leafGrad.addColorStop(1, 'rgba(244,63,94,0)');
    } else {
      leafGrad.addColorStop(0, '#10b981');
      leafGrad.addColorStop(1, 'rgba(16,185,129,0)');
    }
    ctx.fillStyle = leafGrad;
    ctx.beginPath();
    ctx.arc(endX, endY, 8, 0, Math.PI * 2);
    ctx.fill();
  }

  const branchAngle = 0.2 + (Math.sin(zenGame.clicks * 0.05) * 0.05);
  const shrinkFactor = 0.76;
  
  drawZenTree(endX, endY, angle - branchAngle, length * shrinkFactor, depth - 1);
  drawZenTree(endX, endY, angle + branchAngle, length * shrinkFactor, depth - 1);
}

function drawZenIndicators() {
  zenGame.seeds.forEach((seed) => {
    ctx.fillStyle = `rgba(251, 191, 36, ${seed.alpha})`;
    ctx.font = 'bold 11px ' + varFont();
    ctx.textAlign = 'center';
    ctx.fillText(seed.text, seed.x, seed.y);
    
    seed.y -= 1.2;
    seed.alpha -= 0.035;
    seed.life--;
  });

  zenGame.seeds = zenGame.seeds.filter(s => s.life > 0);
}

function runZenGrowthAnimator() {
  if (zenGame.seeds.length === 0) {
    stopGameLoop();
    return;
  }
  renderZenFrame();
  gameLoopId = requestAnimationFrame(runZenGrowthAnimator);
}

function playGameTone(freq, duration) {
  if (!audioCtx) initAudioEngine();
  if (audioCtx.state === 'suspended') audioCtx.resume();
  
  const osc = audioCtx.createOscillator();
  const gain = audioCtx.createGain();
  
  osc.type = 'sine';
  osc.frequency.setValueAtTime(freq, audioCtx.currentTime);
  
  gain.gain.setValueAtTime(0.04, audioCtx.currentTime);
  gain.gain.exponentialRampToValueAtTime(0.00001, audioCtx.currentTime + duration);
  
  osc.connect(gain);
  gain.connect(audioCtx.destination);
  
  osc.start();
  osc.stop(audioCtx.currentTime + duration + 0.05);
}

function varFont() {
  return getComputedStyle(document.body).getPropertyValue('--font-main');
}

// ==========================================================================
// 11. LOCAL UI INITIALIZATION & EVENT HANDLERS
// ==========================================================================
function updateLocalProfileUI() {
  document.getElementById('userLetter').innerText = state.user.name.charAt(0).toUpperCase();
  document.getElementById('userAvatar').style.backgroundColor = state.user.color;
  
  const taskText = state.user.activeTask || 'Relaxing/Idle';
  document.getElementById('roomStatusText').innerText = `${state.user.name} is working on: ${taskText}`;
  
  broadcastStateUpdate();
}

function updateLocalStatsUI() {
  document.getElementById('statFocusTime').innerText = `${state.user.stats.focusMinutes}m`;
  document.getElementById('statCompletedTasks').innerText = state.user.stats.tasksCompleted;
}

function renderTasks() {
  const list = document.getElementById('taskList');
  list.innerHTML = '';
  
  let doneCount = 0;
  
  state.user.tasks.forEach((task, idx) => {
    if (task.completed) doneCount++;
    
    const li = document.createElement('li');
    li.className = 'task-item';
    
    const isCurrentActive = state.user.activeTask === task.text && !task.completed;
    
    li.innerHTML = `
      <input type="checkbox" class="task-checkbox" ${task.completed ? 'checked' : ''} data-idx="${idx}">
      <span class="task-text">${task.text}</span>
      <button class="btn-task-action active-flag ${isCurrentActive ? 'is-active' : ''}" data-idx="${idx}" title="Set as current active focus">
        🎯
      </button>
      <button class="btn-task-action delete" data-idx="${idx}" title="Remove Task">
        ✕
      </button>
    `;
    
    list.appendChild(li);
  });

  document.getElementById('taskCountBadge').innerText = `${doneCount}/${state.user.tasks.length} done`;
  
  list.querySelectorAll('.task-checkbox').forEach(box => {
    box.addEventListener('change', (e) => {
      const idx = parseInt(e.target.getAttribute('data-idx'));
      const oldState = state.user.tasks[idx].completed;
      state.user.tasks[idx].completed = e.target.checked;
      
      if (e.target.checked && !oldState) {
        state.user.stats.tasksCompleted++;
        updateLocalStatsUI();
        appendSystemFeed(`🎉 Checked off task: "${state.user.tasks[idx].text}"`);
        
        if (state.user.activeTask === state.user.tasks[idx].text) {
          state.user.activeTask = '';
        }
      }
      
      persistState();
      updateLocalProfileUI();
      renderTasks();
    });
  });

  list.querySelectorAll('.active-flag').forEach(btn => {
    btn.addEventListener('click', (e) => {
      const idx = parseInt(e.target.closest('button').getAttribute('data-idx'));
      if (state.user.tasks[idx].completed) return;
      
      const newActive = state.user.tasks[idx].text;
      state.user.activeTask = (state.user.activeTask === newActive) ? '' : newActive;
      
      updateLocalProfileUI();
      renderTasks();
    });
  });

  list.querySelectorAll('.delete').forEach(btn => {
    btn.addEventListener('click', (e) => {
      const idx = parseInt(e.target.closest('button').getAttribute('data-idx'));
      const deletedTaskText = state.user.tasks[idx].text;
      state.user.tasks.splice(idx, 1);
      
      if (state.user.activeTask === deletedTaskText) {
        state.user.activeTask = '';
      }
      
      persistState();
      updateLocalProfileUI();
      renderTasks();
    });
  });
}

function setupUIListeners() {
  document.querySelectorAll('.theme-btn').forEach(btn => {
    btn.addEventListener('click', (e) => {
      document.querySelectorAll('.theme-btn').forEach(t => t.classList.remove('active'));
      e.target.classList.add('active');
      const themeName = e.target.getAttribute('data-theme');
      document.body.className = `theme-${themeName}`;
    });
  });

  document.getElementById('usernameInput').addEventListener('input', (e) => {
    state.user.name = e.target.value.trim() || 'Alex';
    persistState();
    updateLocalProfileUI();
  });

  document.querySelectorAll('.color-dot').forEach(dot => {
    dot.addEventListener('click', (e) => {
      document.querySelectorAll('.color-dot').forEach(d => d.classList.remove('active'));
      e.target.classList.add('active');
      state.user.color = e.target.getAttribute('data-color');
      persistState();
      updateLocalProfileUI();
    });
  });

  document.getElementById('addTaskForm').addEventListener('submit', (e) => {
    e.preventDefault();
    const taskInput = document.getElementById('taskInput');
    const text = taskInput.value.trim();
    if (!text) return;
    
    state.user.tasks.push({ text: text, completed: false });
    if (!state.user.activeTask) {
      state.user.activeTask = text;
    }
    
    taskInput.value = '';
    persistState();
    updateLocalProfileUI();
    renderTasks();
  });

  // Sound mixer sliders
  document.getElementById('volumeRain').addEventListener('input', (e) => {
    setSynthVolume('rain', e.target.value);
  });
  document.getElementById('volumeCafe').addEventListener('input', (e) => {
    setSynthVolume('cafe', e.target.value);
  });
  document.getElementById('volumePink').addEventListener('input', (e) => {
    setSynthVolume('pink', e.target.value);
  });
  document.getElementById('volumeWhite').addEventListener('input', (e) => {
    setSynthVolume('white', e.target.value);
  });

  document.getElementById('audioContextInitBtn').addEventListener('click', () => {
    initAudioEngine();
    setSynthVolume('pink', 1);
    setSynthVolume('pink', 0);
  });

  // WebSockets Connect Button
  document.getElementById('wsConnectBtn').addEventListener('click', () => {
    connectWebSocket();
  });

  // Mic Record triggers
  document.getElementById('micBtn').addEventListener('click', () => {
    if (state.isRecording) {
      stopRecording();
    } else {
      startRecording();
    }
  });

  // Chat send triggers
  document.getElementById('chatSendBtn').addEventListener('click', sendChatMessage);
  document.getElementById('chatInput').addEventListener('keydown', (e) => {
    if (e.key === 'Enter') {
      sendChatMessage();
    }
  });

  document.querySelectorAll('.emoji-btn').forEach(btn => {
    btn.addEventListener('click', (e) => {
      const emoji = e.target.getAttribute('data-emoji');
      const chatInput = document.getElementById('chatInput');
      chatInput.value += emoji + ' ';
      chatInput.focus();
    });
  });

  // Timer controls
  document.getElementById('playPauseTimerBtn').addEventListener('click', () => {
    if (state.timer.status === 'running') {
      pauseTimerLogic();
    } else {
      startTimerLogic();
    }
  });

  document.getElementById('resetTimerBtn').addEventListener('click', () => {
    resetTimerLogic();
  });

  document.getElementById('skipTimerBtn').addEventListener('click', () => {
    const nextMode = state.timer.phase === 'focus' ? 'break' : 'focus';
    toggleTimerMode(nextMode);
  });

  document.querySelectorAll('.mode-pill').forEach(pill => {
    pill.addEventListener('click', (e) => {
      const selected = e.target.getAttribute('data-mode');
      toggleTimerMode(selected);
    });
  });

  document.querySelectorAll('.preset-btn').forEach(btn => {
    btn.addEventListener('click', (e) => {
      document.querySelectorAll('.preset-btn').forEach(p => p.classList.remove('active'));
      e.target.classList.add('active');
      
      const mins = parseInt(e.target.getAttribute('data-time'));
      state.timer.totalDuration = mins * 60;
      state.timer.duration = mins * 60;
      state.timer.endTime = null;
      
      resetTimerLogic();
    });
  });

  // Game Modals controls
  document.getElementById('openGamesManualBtn').addEventListener('click', openBreakModal);
  document.getElementById('closeBreakModalBtn').addEventListener('click', closeBreakModal);
  
  document.querySelectorAll('.game-tab').forEach(tab => {
    tab.addEventListener('click', (e) => {
      switchGame(e.target.getAttribute('data-game'));
    });
  });

  document.getElementById('startGameBtn').addEventListener('click', () => {
    document.getElementById('gameOverlay').classList.add('hidden');
    if (state.activeGame === 'flappy') {
      flappyGame.running = true;
      runFlappyGameLoop();
    }
  });

  window.addEventListener('keydown', (e) => {
    const modalActive = !document.getElementById('breakModal').classList.contains('hidden');
    if (modalActive && e.code === 'Space') {
      e.preventDefault();
      if (state.activeGame === 'flappy') {
        handleFlappyInteraction();
      }
    }
  });

  document.getElementById('gameCanvas').addEventListener('mousedown', (e) => {
    const modalActive = !document.getElementById('breakModal').classList.contains('hidden');
    if (modalActive) {
      if (state.activeGame === 'flappy') {
        handleFlappyInteraction();
      } else if (state.activeGame === 'zen') {
        handleZenInteraction(e);
      }
    }
  });
  
  document.getElementById('gameCanvas').addEventListener('touchstart', (e) => {
    const modalActive = !document.getElementById('breakModal').classList.contains('hidden');
    if (modalActive) {
      e.preventDefault();
      if (state.activeGame === 'flappy') {
        handleFlappyInteraction();
      } else if (state.activeGame === 'zen') {
        const touch = e.touches[0];
        handleZenInteraction(touch);
      }
    }
  });
}

// On document load
window.addEventListener('DOMContentLoaded', () => {
  initDB(() => console.log('Voice notes IndexedDB storage connected.'));
  loadPersistedState();
  updateLocalStatsUI();
  
  syncTimerUI();
  updateRoommatesBoard();
  updateRoomCount();
  
  // Connect via Local sync
  setupMultiTabSync();
  
  // Bind handlers
  setupUIListeners();
  
  // Auto attempt WebSocket connection on start
  connectWebSocket();
  
  appendSystemFeed("Room connected! Enter a websocket server URL or co-work locally across multiple tabs.");
});
