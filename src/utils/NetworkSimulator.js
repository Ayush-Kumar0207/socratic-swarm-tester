import gaussian from 'gaussian';

/**
 * Deterministic network degradation wrapper.
 * Intercepts outgoing socket emissions and applies:
 * - Gaussian latency + jitter
 * - probabilistic packet drops
 * - optional network hangs
 */
export class NetworkSimulator {
  /**
   * @param {object} options
   * @param {object} options.socket - socket.io-client instance
   * @param {object} options.profile - profile from NETWORK_PROFILES
   * @param {function} options.rng - seeded random function returning [0, 1)
   * @param {string} [options.botId]
   */
  constructor({ socket, profile, rng, botId = 'bot-unknown' }) {
    if (!socket) throw new Error('NetworkSimulator requires socket');
    if (!profile) throw new Error('NetworkSimulator requires network profile');
    if (!rng) throw new Error('NetworkSimulator requires seeded rng');

    this.socket = socket;
    this.profile = profile;
    this.rng = rng;
    this.botId = botId;

    this.metrics = {
      emitted: 0,
      dropped: 0,
      scheduled: 0,
      totalInjectedLatencyMs: 0,
      hangsTriggered: 0
    };

    const variance = Math.max(1, (profile.jitterStdDevMs || 1) ** 2);
    this.latencyDistribution = gaussian(profile.baseLatencyMs, variance);
  }

  /**
   * Gaussian sample with safety clamps.
   */
  sampleBaseLatencyMs() {
    const sampled = this.latencyDistribution.ppf(this.rng());
    return Math.max(0, Math.round(sampled));
  }

  sampleSpikeMs() {
    const spikeCfg = this.profile.spike;
    if (!spikeCfg || this.rng() > spikeCfg.chance) return 0;
    return Math.round(this.rng() * spikeCfg.maxExtraMs);
  }

  sampleHangMs() {
    const hangCfg = this.profile.hang;
    if (!hangCfg || this.rng() > hangCfg.chance) return 0;
    this.metrics.hangsTriggered += 1;
    return hangCfg.durationMs;
  }

  shouldDropPacket() {
    return this.rng() < (this.profile.dropRate || 0);
  }

  computeDelayMs() {
    const delay = this.sampleBaseLatencyMs() + this.sampleSpikeMs() + this.sampleHangMs();
    return Math.max(0, delay);
  }

  /**
   * Wrapper for socket.emit with deterministic network degradation.
   * Supports optional ACK callback as last argument.
   */
  emit(eventName, ...args) {
    this.metrics.emitted += 1;

    let ack;
    if (args.length > 0 && typeof args[args.length - 1] === 'function') {
      ack = args.pop();
    }

    if (this.shouldDropPacket()) {
      this.metrics.dropped += 1;
      return false;
    }

    const delayMs = this.computeDelayMs();
    this.metrics.scheduled += 1;
    this.metrics.totalInjectedLatencyMs += delayMs;

    setTimeout(() => {
      if (ack) {
        this.socket.emit(eventName, ...args, ack);
      } else {
        this.socket.emit(eventName, ...args);
      }
    }, delayMs);

    return true;
  }

  getMetrics() {
    return {
      ...this.metrics,
      profile: this.profile.key,
      avgInjectedLatencyMs:
        this.metrics.scheduled > 0
          ? this.metrics.totalInjectedLatencyMs / this.metrics.scheduled
          : 0
    };
  }
}

