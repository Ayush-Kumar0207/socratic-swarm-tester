export const NETWORK_PROFILES = {
  FIBER_OPTIC: {
    key: 'FIBER_OPTIC',
    label: 'Fiber Optic',
    baseLatencyMs: 20,
    jitterStdDevMs: 4,
    dropRate: 0.0,
    hang: null
  },
  COFFEE_SHOP_WIFI: {
    key: 'COFFEE_SHOP_WIFI',
    label: 'Coffee Shop WiFi',
    baseLatencyMs: 150,
    jitterStdDevMs: 45,
    dropRate: 0.02,
    spike: {
      chance: 0.12,
      maxExtraMs: 250
    },
    hang: null
  },
  TRAIN_3G: {
    key: 'TRAIN_3G',
    label: '3G Train Ride',
    baseLatencyMs: 500,
    jitterStdDevMs: 120,
    dropRate: 0.1,
    hang: {
      chance: 0.06,
      durationMs: 2000
    }
  }
};

export const NETWORK_PROFILE_KEYS = Object.keys(NETWORK_PROFILES);

