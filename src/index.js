import chalk from 'chalk';
import { Worker } from 'node:worker_threads';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { mkdirSync, writeFileSync } from 'node:fs';
import { NETWORK_PROFILE_KEYS } from './config/networkProfiles.js';
import { createSeededRng } from './utils/seededRandom.js';

// ============================================================================
// SWARM CONFIG
// ============================================================================
const TARGET_URL = process.env.TARGET_URL || 'http://localhost:5000';
const NUM_DEBATERS = Number(process.env.NUM_DEBATERS || 2); // must be even
const NUM_SPECTATORS = Number(process.env.NUM_SPECTATORS || 150);
const TEST_DURATION_MS = Number(process.env.TEST_DURATION_MS || 180000); // 3 mins
const BASE_SEED = process.env.SWARM_SEED || 'socratic-swarm-seed-v1';

if (NUM_DEBATERS % 2 !== 0) {
  throw new Error(`NUM_DEBATERS must be even. Received ${NUM_DEBATERS}.`);
}

const __filename = fileURLToPath(import.meta.url);
const __dirname = resolve(__filename, '..');
const WORKER_PATH = resolve(__dirname, 'botWorker.js');
const RESULTS_DIR = resolve(__dirname, '..', 'results');

const roomsCount = Math.max(1, NUM_DEBATERS / 2);
const rooms = Array.from({ length: roomsCount }, (_, i) => `swarm_room_${i + 1}`);
const rng = createSeededRng(BASE_SEED);

const workers = new Map(); // workerId -> Worker
const workerState = new Map(); // workerId -> latest telemetry snapshot
let spectatorsSpawned = false;

const globalMetrics = {
  totalWorkers: 0,
  debaters: 0,
  spectators: 0,
  activeConnections: 0,
  messagesEmitted: 0,
  messagesReceived: 0,
  droppedPackets: 0,
  rageQuits: 0,
  reconnects: 0,
  maxAckLatencyMs: 0,
  startedAt: Date.now()
};

function pickNetworkProfile() {
  const i = Math.floor(rng() * NETWORK_PROFILE_KEYS.length);
  return NETWORK_PROFILE_KEYS[i];
}

function pickHardwareProfile() {
  return rng() < 0.28 ? 'POTATO_PC' : 'STANDARD';
}

function pickTypingWpm() {
  return rng() < 0.5
    ? Math.floor(40 + rng() * 20) // 40-60
    : Math.floor(70 + rng() * 25); // 70-95
}

function shouldRageQuit() {
  return rng() < 0.1; // 10%
}

function spawnWorker(config) {
  const worker = new Worker(WORKER_PATH, { workerData: config });
  workers.set(config.botId, worker);

  workerState.set(config.botId, {
    role: config.role,
    configuredRoomId: config.roomId || null,
    actualRoomId: config.roomId || null,
    connected: false,
    messagesSent: 0,
    messagesReceived: 0,
    droppedPackets: 0,
    reconnects: 0,
    rageQuitExecuted: false,
    ackLatencyMaxMs: 0
  });

  worker.on('message', (msg) => onWorkerMessage(config.botId, msg));
  worker.on('error', (err) => {
    console.error(chalk.red(`[worker:${config.botId}] error: ${err.message}`));
  });
  worker.on('exit', (code) => {
    if (code !== 0) {
      console.log(chalk.yellow(`[worker:${config.botId}] exited with code ${code}`));
    }
  });
}

function onWorkerMessage(workerId, msg) {
  if (!msg || typeof msg !== 'object') return;
  const snapshot = workerState.get(workerId);
  if (!snapshot) return;

  switch (msg.type) {
    case 'connected':
      snapshot.connected = true;
      break;
    case 'room_assigned':
      snapshot.actualRoomId = msg.actualRoomId || snapshot.actualRoomId;
      // Phase 4: spawn spectator swarm only after debaters report real backend UUID room.
      if (
        !spectatorsSpawned &&
        snapshot.role === 'debater' &&
        snapshot.actualRoomId
      ) {
        spawnSpectatorsForResolvedRoom(snapshot.actualRoomId);
      }
      break;
    case 'disconnected':
      snapshot.connected = false;
      break;
    case 'error':
      console.log(chalk.red(`[worker:${workerId}] ${msg.message || 'Unknown connection error'}`));
      break;
    case 'connect_error':
      console.log(chalk.red(`[worker:${workerId}] ${msg.message || 'Unknown connect_error'}`));
      break;
    case 'message_sent':
      snapshot.messagesSent += 1;
      break;
    case 'packet_dropped':
      snapshot.droppedPackets += 1;
      break;
    case 'reconnected':
      snapshot.reconnects = msg.reconnects || snapshot.reconnects + 1;
      break;
    case 'rage_quit':
      snapshot.rageQuitExecuted = true;
      snapshot.connected = false;
      break;
    case 'ack_latency':
      snapshot.ackLatencyMaxMs = Math.max(snapshot.ackLatencyMaxMs, msg.latencyMs || 0);
      break;
    case 'telemetry':
    case 'final':
      snapshot.actualRoomId = msg.actualRoomId || snapshot.actualRoomId;
      snapshot.connected = !!msg.connected;
      snapshot.messagesSent = Math.max(snapshot.messagesSent, msg.messagesSent || 0);
      snapshot.messagesReceived = Math.max(snapshot.messagesReceived, msg.messagesReceived || 0);
      snapshot.droppedPackets = Math.max(snapshot.droppedPackets, msg.droppedPackets || 0);
      snapshot.reconnects = Math.max(snapshot.reconnects, msg.reconnects || 0);
      snapshot.rageQuitExecuted = snapshot.rageQuitExecuted || !!msg.rageQuitExecuted;
      snapshot.ackLatencyMaxMs = Math.max(snapshot.ackLatencyMaxMs, msg.ackLatencyMaxMs || 0);
      break;
    default:
      break;
  }

  workerState.set(workerId, snapshot);
}

function recomputeGlobalMetrics() {
  const next = {
    ...globalMetrics,
    activeConnections: 0,
    messagesEmitted: 0,
    messagesReceived: 0,
    droppedPackets: 0,
    rageQuits: 0,
    reconnects: 0,
    maxAckLatencyMs: 0
  };

  for (const [, s] of workerState) {
    if (s.connected) next.activeConnections += 1;
    next.messagesEmitted += s.messagesSent || 0;
    next.messagesReceived += s.messagesReceived || 0;
    next.droppedPackets += s.droppedPackets || 0;
    next.reconnects += s.reconnects || 0;
    if (s.rageQuitExecuted) next.rageQuits += 1;
    next.maxAckLatencyMs = Math.max(next.maxAckLatencyMs, s.ackLatencyMaxMs || 0);
  }

  Object.assign(globalMetrics, next);
}

function printBanner() {
  console.log(chalk.cyan.bold('\n⚙️  Socratic Swarm Tester — Phase 2\n'));
  console.log(chalk.gray(`Target URL        : ${TARGET_URL}`));
  console.log(chalk.gray(`Debaters          : ${NUM_DEBATERS}`));
  console.log(chalk.gray(`Spectators        : ${NUM_SPECTATORS}`));
  console.log(chalk.gray(`Rooms             : ${roomsCount}`));
  console.log(chalk.gray(`Duration          : ${(TEST_DURATION_MS / 1000).toFixed(0)}s`));
  console.log(chalk.gray(`DeterministicSeed : ${BASE_SEED}\n`));
}

function printReport(reason) {
  recomputeGlobalMetrics();
  const elapsedSec = ((Date.now() - globalMetrics.startedAt) / 1000).toFixed(1);

  const line = chalk.gray('─'.repeat(74));
  console.log('\n' + line);
  console.log(chalk.bold.cyan(` Swarm Report (${reason}) `));
  console.log(line);

  const rows = [
    ['Elapsed Time', `${elapsedSec}s`],
    ['Active Connections', `${globalMetrics.activeConnections}/${globalMetrics.totalWorkers}`],
    ['Debaters / Spectators', `${globalMetrics.debaters} / ${globalMetrics.spectators}`],
    ['Total Messages Emitted', String(globalMetrics.messagesEmitted)],
    ['Total Messages Received', String(globalMetrics.messagesReceived)],
    ['Simulated Dropped Packets', String(globalMetrics.droppedPackets)],
    ['Rage Quits Executed', String(globalMetrics.rageQuits)],
    ['Reconnections', String(globalMetrics.reconnects)],
    ['Max Server ACK Latency', `${globalMetrics.maxAckLatencyMs} ms`]
  ];

  const width = 34;
  for (const [k, v] of rows) {
    const key = chalk.white(k.padEnd(width, ' '));
    const val = chalk.green(v);
    console.log(`${key} ${chalk.gray('│')} ${val}`);
  }

  console.log(line + '\n');
}

function computeRoomReportRows() {
  const roomMap = new Map();

  for (const [, s] of workerState) {
    const roomKey = s.actualRoomId || s.configuredRoomId || 'unassigned';
    if (!roomMap.has(roomKey)) {
      roomMap.set(roomKey, {
        roomId: roomKey,
        debaters: 0,
        spectators: 0,
        activeConnections: 0,
        messagesSent: 0,
        messagesReceived: 0,
        droppedPackets: 0,
        rageQuits: 0,
        reconnects: 0,
        maxAckLatencyMs: 0
      });
    }
    const row = roomMap.get(roomKey);
    if (s.role === 'debater') row.debaters += 1;
    if (s.role === 'spectator') row.spectators += 1;
    if (s.connected) row.activeConnections += 1;
    row.messagesSent += s.messagesSent || 0;
    row.messagesReceived += s.messagesReceived || 0;
    row.droppedPackets += s.droppedPackets || 0;
    row.reconnects += s.reconnects || 0;
    if (s.rageQuitExecuted) row.rageQuits += 1;
    row.maxAckLatencyMs = Math.max(row.maxAckLatencyMs, s.ackLatencyMaxMs || 0);
  }

  return Array.from(roomMap.values()).sort((a, b) => a.roomId.localeCompare(b.roomId));
}

function printPerRoomReport() {
  const rows = computeRoomReportRows();
  const line = chalk.gray('─'.repeat(96));
  console.log(line);
  console.log(chalk.bold.cyan(' Per-Room Report '));
  console.log(line);
  for (const row of rows) {
    const label = chalk.white(row.roomId.padEnd(18, ' '));
    const info = [
      `db:${row.debaters}`,
      `sp:${row.spectators}`,
      `conn:${row.activeConnections}`,
      `msg:${row.messagesSent}`,
      `drop:${row.droppedPackets}`,
      `rq:${row.rageQuits}`,
      `maxAck:${row.maxAckLatencyMs}ms`
    ].join('  ');
    console.log(`${label} ${chalk.gray('│')} ${chalk.green(info)}`);
  }
  console.log(line + '\n');
}

function exportResults(reason) {
  recomputeGlobalMetrics();
  const elapsedMs = Date.now() - globalMetrics.startedAt;
  const endedAt = Date.now();
  const roomRows = computeRoomReportRows();
  const workerRows = Array.from(workerState.entries()).map(([botId, s]) => ({
    botId,
    role: s.role,
    configuredRoomId: s.configuredRoomId || '',
    actualRoomId: s.actualRoomId || '',
    connected: s.connected ? 1 : 0,
    messagesSent: s.messagesSent || 0,
    messagesReceived: s.messagesReceived || 0,
    droppedPackets: s.droppedPackets || 0,
    reconnects: s.reconnects || 0,
    rageQuitExecuted: s.rageQuitExecuted ? 1 : 0,
    maxAckLatencyMs: s.ackLatencyMaxMs || 0
  }));

  mkdirSync(RESULTS_DIR, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  const jsonPath = resolve(RESULTS_DIR, `swarm-results-${stamp}.json`);
  const csvPath = resolve(RESULTS_DIR, `swarm-results-${stamp}.csv`);

  const jsonPayload = {
    reason,
    startedAt: globalMetrics.startedAt,
    endedAt,
    elapsedMs,
    config: {
      TARGET_URL,
      NUM_DEBATERS,
      NUM_SPECTATORS,
      TEST_DURATION_MS,
      BASE_SEED
    },
    summary: {
      ...globalMetrics
    },
    perRoom: roomRows,
    perWorker: workerRows
  };
  writeFileSync(jsonPath, JSON.stringify(jsonPayload, null, 2), 'utf-8');

  const headers = [
    'botId',
    'role',
    'configuredRoomId',
    'actualRoomId',
    'connected',
    'messagesSent',
    'messagesReceived',
    'droppedPackets',
    'reconnects',
    'rageQuitExecuted',
    'maxAckLatencyMs'
  ];
  const csvLines = [headers.join(',')];
  for (const row of workerRows) {
    csvLines.push(headers.map(h => JSON.stringify(row[h] ?? '')).join(','));
  }
  writeFileSync(csvPath, csvLines.join('\n'), 'utf-8');

  console.log(chalk.gray(`Exported JSON: ${jsonPath}`));
  console.log(chalk.gray(`Exported CSV : ${csvPath}`));
}

let shuttingDown = false;
async function shutdown(reason = 'manual') {
  if (shuttingDown) return;
  shuttingDown = true;

  for (const [, worker] of workers) {
    worker.postMessage({ type: 'shutdown' });
  }

  // Give workers a short window to flush final telemetry.
  await new Promise(r => setTimeout(r, 750));

  for (const [, worker] of workers) {
    try {
      await worker.terminate();
    } catch {
      // ignore
    }
  }

  printReport(reason);
  printPerRoomReport();
  exportResults(reason);
  process.exit(0);
}

function createDebaterConfigs() {
  const configs = [];
  let debaterIndex = 0;
  for (let roomIdx = 0; roomIdx < roomsCount; roomIdx++) {
    const pairRoles = ['Critic', 'Defender'];
    const matchmakingTopicId = `swarm-topic-${roomIdx}`;
    for (let j = 0; j < 2; j++) {
      const botId = `debater_${debaterIndex + 1}`;
      const cfg = {
        botId,
        role: 'debater',
        debateRole: pairRoles[j],
        roomId: null,
        matchmakingTopicId,
        targetUrl: TARGET_URL,
        networkProfileKey: pickNetworkProfile(),
        hardwareProfile: pickHardwareProfile(),
        typingWPM: pickTypingWpm(),
        rageQuitter: shouldRageQuit(),
        seededId: `${BASE_SEED}:${botId}`,
        debateTopicIndex: roomIdx,
        startDelayMs: Math.floor(rng() * 1500)
      };
      configs.push(cfg);
      debaterIndex += 1;
      if (debaterIndex >= NUM_DEBATERS) return configs;
    }
  }
  return configs;
}

function createSpectatorConfigsForResolvedRoom(resolvedRoomId) {
  const configs = [];
  for (let i = 0; i < NUM_SPECTATORS; i++) {
    const botId = `spectator_${i + 1}`;
    configs.push({
      botId,
      role: 'spectator',
      roomId: resolvedRoomId,
      targetUrl: TARGET_URL,
      networkProfileKey: pickNetworkProfile(),
      hardwareProfile: pickHardwareProfile(),
      typingWPM: 0,
      rageQuitter: false,
      seededId: `${BASE_SEED}:${botId}`,
      debateTopicIndex: 0,
      startDelayMs: Math.floor(rng() * 3000)
    });
  }
  return configs;
}

function spawnSpectatorsForResolvedRoom(resolvedRoomId) {
  if (spectatorsSpawned) return;
  spectatorsSpawned = true;
  const spectators = createSpectatorConfigsForResolvedRoom(resolvedRoomId);
  spectators.forEach(spawnWorker);
  globalMetrics.spectators = spectators.length;
  globalMetrics.totalWorkers += spectators.length;
  console.log(chalk.green(`\n[orchestrator] Spectator swarm spawned: ${spectators.length} -> room ${resolvedRoomId}\n`));
}

function start() {
  printBanner();
  const debaters = createDebaterConfigs();
  // Phase 4: Start only debaters first. Spectators spawn after real room assignment.
  globalMetrics.totalWorkers = debaters.length;
  globalMetrics.debaters = debaters.length;
  globalMetrics.spectators = 0;

  debaters.forEach(spawnWorker);

  // Safety notice if debaters never reach room assignment.
  setTimeout(() => {
    if (!spectatorsSpawned && !shuttingDown) {
      console.log(chalk.yellow('\n[orchestrator] Waiting for debater room assignment... spectators not spawned yet.\n'));
    }
  }, 12000);

  const pulse = setInterval(() => {
    if (shuttingDown) return clearInterval(pulse);
    recomputeGlobalMetrics();
    process.stdout.write(
      `${chalk.gray('swarm>')} ` +
      `${chalk.cyan(`conn ${globalMetrics.activeConnections}/${globalMetrics.totalWorkers}`)} ` +
      `${chalk.gray('·')} ${chalk.yellow(`msg ${globalMetrics.messagesEmitted}`)} ` +
      `${chalk.gray('·')} ${chalk.magenta(`drop ${globalMetrics.droppedPackets}`)} ` +
      `${chalk.gray('·')} ${chalk.red(`rq ${globalMetrics.rageQuits}`)}\r`
    );
  }, 1200);

  setTimeout(() => shutdown('timeout'), TEST_DURATION_MS);
  process.on('SIGINT', () => shutdown('SIGINT'));
}

start();

