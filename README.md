# Socratic Swarm Tester

Deterministic load-testing and network simulation harness for **The Socratic Arena**.

## Scope in this phase

- Project scaffold
- Mock debate corpus
- Network simulation utility (Gaussian latency + packet drop + hangs)

> Worker-thread bot runtime and orchestrator logic are intentionally deferred to the next phase.

## Structure

```txt
socratic-swarm-tester/
  data/
    mock_debates.json
  src/
    config/
      networkProfiles.js
    utils/
      seededRandom.js
      NetworkSimulator.js
    index.js
  package.json
```

## Run (Phase 2)

```bash
cd socratic-swarm-tester
npm install
npm start
```

Optional env overrides:

- `TARGET_URL` (default: `http://localhost:5000`)
- `NUM_DEBATERS` (default: `2`, must be even)
- `NUM_SPECTATORS` (default: `150`)
- `TEST_DURATION_MS` (default: `180000`)
- `SWARM_SEED` (default deterministic seed)

