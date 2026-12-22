export function validateEnv(
  config: Record<string, unknown>,
): Record<string, unknown> {
  const requiredNumberKeys = [
    "APP_PORT",
    "NATS_TIMEOUT_MS",
    "JETSTREAM_PUBLISH_TIMEOUT_MS",
    "PIPELINE_CONFIG_REFRESH_MS",
    "PIPELINE_CONFIG_MAX_AGE_MS",
  ];

  for (const key of requiredNumberKeys) {
    const rawValue = config[key];
    if (
      rawValue !== undefined &&
      (!/^[0-9]+$/.test(String(rawValue)) ||
        Number(rawValue) < 1 ||
        Number(rawValue) > 2147483647)
    ) {
      throw new Error(`Environment variable ${key} must be a positive integer`);
    }
  }

  if (Boolean(config.NATS_USER) !== Boolean(config.NATS_PASSWORD)) {
    throw new Error("NATS_USER and NATS_PASSWORD must be configured together");
  }
  if (
    config.LOG_EMAIL_HMAC_KEY &&
    String(config.LOG_EMAIL_HMAC_KEY).length < 32
  ) {
    throw new Error("LOG_EMAIL_HMAC_KEY must have at least 32 characters");
  }
  if (
    Number(config.PIPELINE_CONFIG_REFRESH_MS ?? 30000) >=
    Number(config.PIPELINE_CONFIG_MAX_AGE_MS ?? 120000)
  ) {
    throw new Error(
      "PIPELINE_CONFIG_MAX_AGE_MS must exceed PIPELINE_CONFIG_REFRESH_MS",
    );
  }
  return config;
}
