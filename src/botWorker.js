import { parentPort, workerData } from 'node:worker_threads';
import { io } from 'socket.io-client';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { NetworkSimulator } from './utils/NetworkSimulator.js';
import { NETWORK_PROFILES } from './config/networkProfiles.js';
import { createSeededRng } from './utils/seededRandom.js';

const {
  botId,
  role, // 'debater' | 'spectator'
  debateRole, // 'Critic' | 'Defender' for debaters
  roomId,
  matchmakingTopicId,
  targetUrl,
  networkProfileKey,
  hardwareProfile, // 'STANDARD' | 'POTATO_PC'
  typingWPM = 60,
  rageQuitter = false,
  rageQuitWindowMs = { min: 30000, max: 90000 },
  seededId = `${Date.now()}-${Math.random()}`,
  debateTopicIndex = 0,
  startDelayMs = 0
} = workerData;

const rng = createSeededRng(`${seededId}:${botId}:${roomId}`);
const profile = NETWORK_PROFILES[networkProfileKey] || NETWORK_PROFILES.FIBER_OPTIC;

const socket = io(targetUrl, {
  auth: {
    token: 'SWARM_SECRET_OVERRIDE_123'
  },
  transports: ['websocket', 'polling'],
  autoConnect: true,
  reconnection: true,
  reconnectionAttempts: Infinity,
  reconnectionDelay: 400,
  timeout: 15000
});

const net = new NetworkSimulator({
  socket,
  profile,
  rng,
  botId
});

const corpusPath = resolve(process.cwd(), 'data', 'mock_debates.json');
const corpus = JSON.parse(readFileSync(corpusPath, 'utf-8'));
const selectedDebate = corpus.debates[debateTopicIndex % corpus.debates.length];

const state = {
  connected: false,
  joinedRoom: false,
  reconnects: 0,
  messagesSent: 0,
  messagesReceived: 0,
  ackCount: 0,
  ackLatencyTotalMs: 0,
  ackLatencyMaxMs: 0,
  rageQuitExecuted: false,
  debateCursor: 0,
  waitingReplyTimeout: null,
  heartbeat: null,
  plannedExit: false,
  actualRoomId: role === 'spectator' ? roomId : null
};

function post(type, payload = {}) {
  parentPort?.postMessage({
    type,
    botId,
    role,
    roomId,
    actualRoomId: state?.actualRoomId || null,
    ...payload
  });
}

function wordsCount(text) {
  return (text || '').trim().split(/\s+/).filter(Boolean).length;
}

function randomInt(min, max) {
  return Math.floor(min + rng() * (max - min + 1));
}

function maybeBurnCpuOnHeavyPayload(eventName, payload) {
  if (hardwareProfile !== 'POTATO_PC') return;
  const heavyEvent =
    eventName === 'new_turn' ||
    eventName === 'time_sync' ||
    eventName === 'spectator_sync' ||
    eventName === 'affective_aura_update' ||
    (Array.isArray(payload?.transcript) && payload.transcript.length > 0);

  if (!heavyEvent) return;

  const burnMs = randomInt(100, 150);
  const start = Date.now();
  while (Date.now() - start < burnMs) {
    // Intentional sync burn: emulates UI main-thread jank on low-end devices.
  }
}

function getDebaterMessages() {
  if (debateRole === 'Critic') return selectedDebate.criticMessages || [];
  return selectedDebate.defenderMessages || [];
}

function emitSubmitTurn(message, tone = 'neutral') {
  if (!state.actualRoomId) return;
  const sentAt = Date.now();
  const emitted = net.emit('submit_turn', { roomId: state.actualRoomId, message, tone }, () => {
    const latency = Date.now() - sentAt;
    state.ackCount += 1;
    state.ackLatencyTotalMs += latency;
    state.ackLatencyMaxMs = Math.max(state.ackLatencyMaxMs, latency);
    post('ack_latency', { latencyMs: latency });
  });
  if (emitted) {
    state.messagesSent += 1;
    post('message_sent', { event: 'submit_turn' });
  } else {
    post('packet_dropped', { event: 'submit_turn' });
  }
}

function scheduleDebaterReply(opponentText) {
  if (state.rageQuitExecuted || state.plannedExit) return;
  const myMessages = getDebaterMessages();
  if (state.debateCursor >= myMessages.length) return;

  const nextReply = myMessages[state.debateCursor];
  const readingDelayMs = (wordsCount(opponentText) / 250) * 60_000;
  const thinkingDelayMs = randomInt(2000, 5000);
  const typingDelayMs = (wordsCount(nextReply) / Math.max(typingWPM, 20)) * 60_000;
  const totalDelayMs = Math.round(readingDelayMs + thinkingDelayMs + typingDelayMs);

  if (state.waitingReplyTimeout) clearTimeout(state.waitingReplyTimeout);
  state.waitingReplyTimeout = setTimeout(() => {
    emitSubmitTurn(nextReply, 'neutral');
    state.debateCursor += 1;
  }, totalDelayMs);

  post('reply_scheduled', {
    readingDelayMs: Math.round(readingDelayMs),
    thinkingDelayMs,
    typingDelayMs: Math.round(typingDelayMs),
    totalDelayMs
  });
}

function setupRageQuit() {
  if (!rageQuitter || role !== 'debater') return;
  const when = randomInt(rageQuitWindowMs.min, rageQuitWindowMs.max);
  setTimeout(() => {
    if (state.rageQuitExecuted || state.plannedExit) return;
    if (!socket.connected) return;
    state.rageQuitExecuted = true;
    post('rage_quit', { afterMs: when });
    try {
      socket.io.engine?.transport?.close();
    } catch {
      socket.disconnect();
    }
  }, when);
}

function joinRoomFlow() {
  if (state.joinedRoom) return;

  if (role === 'spectator') {
    const emitted = net.emit('join_as_spectator', state.actualRoomId);
    if (!emitted) post('packet_dropped', { event: 'join_as_spectator' });
    state.joinedRoom = true;
    post('joined_room');
    return;
  }

  // Debater path: queue-based matchmaking by topic, then rejoin assigned room.
  const topicId = matchmakingTopicId || `swarm-topic-${debateTopicIndex}`;
  const topicTitle = selectedDebate.topic;
  const preferredRole = debateRole || 'Random';
  const emitted = net.emit('join_queue', { topicId, topicTitle, preferredRole });
  if (!emitted) post('packet_dropped', { event: 'join_queue' });
}

socket.on('connect', () => {
  state.connected = true;
  post('connected', { socketId: socket.id });

  // Authenticate-ish hook expected by backend for online presence.
  net.emit('user_online', {
    id: `swarm-${botId}`,
    email: `${botId}@swarm.local`,
    username: botId,
    elo_rating: 1200
  });

  setTimeout(joinRoomFlow, startDelayMs);
  setupRageQuit();
});

socket.io.on('reconnect', () => {
  state.reconnects += 1;
  post('reconnected', { reconnects: state.reconnects });
});

socket.on('match_found', (payload) => {
  maybeBurnCpuOnHeavyPayload('match_found', payload);
  state.messagesReceived += 1;

  if (role !== 'debater') return;
  if (!payload?.roomId) return;
  state.actualRoomId = payload.roomId;
  post('room_assigned', { actualRoomId: state.actualRoomId });
  // Do not call rejoin_match here:
  // server already places both players in the room during matchmaking.
  // rejoin_match is for authenticated reconnect scenarios.
  state.joinedRoom = true;
  post('joined_room');

  // Critic starts in this backend. Seed the first message.
  if (debateRole === 'Critic' && state.debateCursor === 0) {
    const openDelayMs = randomInt(1000, 3500);
    setTimeout(() => {
      if (state.rageQuitExecuted || state.plannedExit) return;
      const opener = getDebaterMessages()[0];
      if (!opener) return;
      emitSubmitTurn(opener, 'neutral');
      state.debateCursor = 1;
    }, openDelayMs);
  }
});

socket.on('new_turn', (payload) => {
  maybeBurnCpuOnHeavyPayload('new_turn', payload);
  state.messagesReceived += 1;

  if (role !== 'debater') return;
  const transcript = payload?.transcript || [];
  const last = transcript[transcript.length - 1];
  if (!last) return;
  if (last.speaker === debateRole) return; // Ignore own speech echo.

  scheduleDebaterReply(last.text || '');
});

socket.on('spectator_sync', (payload) => {
  maybeBurnCpuOnHeavyPayload('spectator_sync', payload);
  state.messagesReceived += 1;
});

socket.on('time_sync', (payload) => {
  maybeBurnCpuOnHeavyPayload('time_sync', payload);
  state.messagesReceived += 1;
});

socket.on('match_over', () => {
  state.messagesReceived += 1;
  post('match_over');
});

socket.on('disconnect', (reason) => {
  state.connected = false;
  post('disconnected', { reason });
});

socket.on('connect_error', (err) => {
  const msg = `Connection failed: ${err?.message || 'unknown'}`;
  // Explicit error channel for orchestrator diagnostics
  parentPort?.postMessage({ type: 'error', botId, role, roomId, actualRoomId: state.actualRoomId, message: msg });
  // Keep structured event for telemetry consumers
  post('connect_error', { message: msg });
});

state.heartbeat = setInterval(() => {
  const nm = net.getMetrics();
  post('telemetry', {
    connected: state.connected,
    joinedRoom: state.joinedRoom,
    messagesSent: state.messagesSent,
    messagesReceived: state.messagesReceived,
    reconnects: state.reconnects,
    droppedPackets: nm.dropped,
    netScheduled: nm.scheduled,
    avgInjectedLatencyMs: nm.avgInjectedLatencyMs,
    ackCount: state.ackCount,
    ackLatencyAvgMs: state.ackCount > 0 ? state.ackLatencyTotalMs / state.ackCount : 0,
    ackLatencyMaxMs: state.ackLatencyMaxMs,
    rageQuitExecuted: state.rageQuitExecuted
  });
}, 2500);

parentPort?.on('message', (msg) => {
  if (!msg || typeof msg !== 'object') return;
  if (msg.type === 'shutdown') {
    state.plannedExit = true;
    if (state.waitingReplyTimeout) clearTimeout(state.waitingReplyTimeout);
    if (state.heartbeat) clearInterval(state.heartbeat);
    socket.disconnect();
    const nm = net.getMetrics();
    post('final', {
      connected: false,
      messagesSent: state.messagesSent,
      messagesReceived: state.messagesReceived,
      reconnects: state.reconnects,
      droppedPackets: nm.dropped,
      avgInjectedLatencyMs: nm.avgInjectedLatencyMs,
      ackCount: state.ackCount,
      ackLatencyAvgMs: state.ackCount > 0 ? state.ackLatencyTotalMs / state.ackCount : 0,
      ackLatencyMaxMs: state.ackLatencyMaxMs,
      rageQuitExecuted: state.rageQuitExecuted
    });
    setTimeout(() => process.exit(0), 100);
  }
});

