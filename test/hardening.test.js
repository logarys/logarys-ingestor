import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ConfigService } from "@nestjs/config";
import { IngestService } from "../dist/ingest/services/ingest.service.js";
import { PipelineTokenService } from "../dist/ingest/services/pipeline-token.service.js";
import { EngineFactoryService } from "../dist/ingest/services/engine-factory.service.js";
import { PipelineConfigService } from "../dist/pipelines/services/pipeline-config.service.js";
import { PipelineService } from "../dist/pipelines/services/pipeline.service.js";
import { PipelineConfigController } from "../dist/pipelines/controllers/pipeline-config.controller.js";
import { validateEnv } from "../dist/config/env.validation.js";
import { HealthController } from "../dist/health.controller.js";
import { NatsJetstreamService } from "../dist/broker/services/nats-jetstream.service.js";
import { rawPipeline } from "./helpers.js";

function environment(t, values) {
  for (const [name, value] of Object.entries(values)) {
    const old = process.env[name];
    t.after(() => {
      if (old === undefined) delete process.env[name];
      else process.env[name] = old;
    });
    process.env[name] = value;
  }
}

function ingestor(pipeline, publish) {
  return new IngestService(
    { getPipeline: () => pipeline },
    new PipelineTokenService(),
    new EngineFactoryService(),
    { publish },
  );
}

test("single retries have a pipeline-scoped identity, distinct contents have distinct NATS IDs", async () => {
  const events = [];
  const submit = (source, raw, key) =>
    ingestor(rawPipeline(source), (subject, event, headers) =>
      events.push({ event, headers }),
    ).ingest(source, { raw }, { headers: { "idempotency-key": key } });
  const a = await submit("one", "hello", "stable");
  const b = await submit("one", "hello", "stable");
  assert.equal(a.eventId, b.eventId);
  assert.notEqual(a.eventId, (await submit("two", "hello", "stable")).eventId);
  assert.equal(a.eventId, (await submit("one", "changed", "stable")).eventId);
  assert.notEqual(
    (await submit("one", "hello")).eventId,
    (await submit("one", "hello")).eventId,
  );
  assert.equal(events[0].event.eventId, a.eventId);
  assert.equal(
    events[0].headers["Nats-Msg-Id"],
    events[1].headers["Nats-Msg-Id"],
  );
  assert.notEqual(
    events[0].headers["Nats-Msg-Id"],
    events[3].headers["Nats-Msg-Id"],
  );
  await assert.rejects(submit("one", "hello", " "), { status: 400 });
});

test("Strict PHP, mail and Stripe fields are sanitized before publication and in the response", async (t) => {
  environment(t, {
    LOG_EMAIL_HMAC_KEY: "k".repeat(32),
    LOG_STRICT_SOURCES: "checkout, payments",
  });
  const events = [];
  const service = ingestor(
    rawPipeline("payments", { parser: { type: "json" } }),
    (subject, event) => events.push(event),
  );
  const raw = JSON.stringify({
    level: "error",
    message: "Failed mail to person@example.test",
    timestamp: "2026-01-03T08:40:00+01:00",
    email: "person@example.test",
    domain: "payment-mail",
    eventId: "evt-1",
    data: {
      id: "pi_123",
      cardNumber: "discard-card",
      client_secret: "discard-secret",
      body: "discard-body",
      headers: { Cookie: "discard-cookie" },
      extraPaymentData: "discard-data",
      trace: [{ file: "payment.php", line: 42, args: ["discard-argument"] }],
    },
  });
  const response = await service.ingest("payments", { raw }, {});
  assert.equal(
    response.eventId,
    (await service.ingest("payments", { raw }, {})).eventId,
  );
  assert.equal(response.normalizedLog.level, "ERROR");
  assert.equal(response.normalizedLog.timestamp, "2026-01-03T07:40:00.000Z");
  const { extra } = response.normalizedLog.context;
  assert.equal(response.normalizedLog.context.raw, undefined);
  assert.match(extra.email, /^email:[a-f0-9]{32}$/);
  assert.ok(response.normalizedLog.message.includes(extra.email));
  assert.deepEqual(extra.data.trace, [{ file: "payment.php", line: 42 }]);
  assert.equal(extra.data.id, "pi_123");
  assert.doesNotMatch(
    JSON.stringify({ events, response }),
    /discard-|person@example/,
  );
});

test("plain text and metadata are scrubbed, invalid JSON never leaves via parser errors", async () => {
  const events = [];
  const publish = (subject, event) => events.push(event);
  const raw =
    "GET /home?token=discard-query Authorization: Bearer discard-credential";
  const single = await ingestor(rawPipeline("one"), publish).ingest(
    "one",
    {
      raw,
      metadata: {
        requestId: "r",
        authToken: "discard-auth",
        nested: { password: "discard-pwd" },
      },
    },
    {},
  );
  assert.equal(single.normalizedLog.context.extra.requestId, "r");
  assert.doesNotMatch(JSON.stringify(events), /discard/);
  const json = ingestor(
    rawPipeline("two", { parser: { type: "json" } }),
    publish,
  );
  await assert.rejects(
    json.ingest("two", { raw: "{discard-me}" }, {}),
    (e) => e.status === 400 && !e.message.includes("discard"),
  );
  assert.equal(events.length, 1);
});

test("malformed Loki batches send nothing; retries preserve distinct IDs even after partial publication", async () => {
  const events = [];
  let fail = true;
  const pipeline = rawPipeline("loki", { parser: { type: "loki" } });
  const service = ingestor(pipeline, async (subject, event) => {
    events.push(event);
    if (fail && events.length === 2) throw new Error("transport timeout");
  });
  const row = ["1777689335000000000", "level=error msg=oops"];
  const send = (values) =>
    service.ingest(
      "loki",
      { streams: [{ stream: { job: "test" }, values }] },
      {},
    );
  for (const invalid of [
    ["123", {}],
    ["xxx", "bad"],
    null,
    ["123", ""],
    ["123", "valid", { label: 1 }],
  ]) {
    await assert.rejects(send([row, invalid]), { status: 400 });
  }
  assert.equal(events.length, 0);
  await assert.rejects(
    send([row, row]),
    (e) => e.status === 503 && e.response.confirmedCount === 1,
  );
  fail = false;
  const retried = await send([row, row]);
  assert.equal(new Set(retried.eventIds).size, 2);
  assert.deepEqual(
    retried.eventIds,
    events.slice(0, 2).map((event) => event.eventId),
  );
});

test("missing security mode and empty tokens are denied, explicitly anonymous remains compatible", () => {
  const validator = new PipelineTokenService();
  for (const security of [
    undefined,
    {},
    { mode: "header", token: "" },
    { mode: "invalid" },
  ]) {
    assert.throws(() => validator.validate({ headers: {} }, { security }), {
      status: 403,
    });
  }
  validator.validate({}, { security: { mode: "none" } });
  validator.validate(
    { headers: { "x-token": "value" } },
    { security: { mode: "header", token: "value" } },
  );
});

async function files(t) {
  const dir = await mkdtemp(join(tmpdir(), "logarys-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const files = new PipelineConfigService(
    new ConfigService({
      confPipelinesDir: dir,
      confFile: join(dir, "defaults.conf"),
    }),
  );
  return { dir, files };
}

test("atomic local mirror writes only changes, does not re-import revoked credentials after restart", async (t) => {
  environment(t, {
    STORAGE_MANAGER_URL: "http://storage",
    PIPELINE_IMPORT_LOCAL_ON_EMPTY: "true",
  });
  const { dir, files: config } = await files(t);
  const first = rawPipeline("one");
  const second = rawPipeline("two");
  await config.replacePipelines([first, second]);
  const check = () => stat(join(dir, "one.json"));
  const old = await check();
  assert.equal(old.mode & 0o777, 0o600);
  await config.replacePipelines([first, second]);
  await config.replacePipelines([first, { ...second, enabled: false }]);
  assert.equal((await check()).ino, old.ino);
  await config.replacePipelines([{ ...first, enabled: false }]);
  assert.notEqual((await check()).ino, old.ino);
  let posts = 0;
  const service = new PipelineService(config, {
    axiosRef: {
      get: async () => ({ data: [] }),
      post: async () => posts++,
    },
  });
  await service.initFromFileOrRemote();
  assert.equal(posts, 0);
  assert.equal(service.getAllCached().length, 0);
  assert.deepEqual(await readdir(dir), [".remote-synced"]);
});

test("a failed or malformed remote read never triggers local import, even with seed enabled", async (t) => {
  environment(t, {
    STORAGE_MANAGER_URL: "http://storage",
    PIPELINE_IMPORT_LOCAL_ON_EMPTY: "true",
  });
  const { dir, files: config } = await files(t);
  await writeFile(join(dir, "seed.json"), JSON.stringify(rawPipeline("seed")));
  let posts = 0;
  for (const get of [
    async () => {
      throw new Error("offline");
    },
    async () => ({ data: {} }),
  ]) {
    const service = new PipelineService(config, {
      axiosRef: { get, post: async () => posts++ },
    });
    await assert.rejects(service.initFromFileOrRemote(), { status: 503 });
    assert.equal(posts, 0);
    assert.throws(() => service.getPipeline("seed"), { status: 503 });
  }
});

test("ingestion stops for stale or revoked configuration, authenticated reload replaces the cache", async (t) => {
  environment(t, {
    STORAGE_MANAGER_URL: "http://storage",
    PIPELINE_CONFIG_MAX_AGE_MS: "120000",
  });
  const { files: config } = await files(t);
  const pipeline = rawPipeline("one");
  let get = async () => ({ data: [pipeline] });
  const service = new PipelineService(config, {
    axiosRef: { get: () => get() },
  });
  await service.initFromFileOrRemote();
  const controller = new PipelineConfigController(service);
  const health = new HealthController({ isReady: async () => true }, service);
  assert.equal((await health.ready()).status, "ok");
  get = async () => {
    throw new Error("offline");
  };
  await assert.rejects(service.refresh(), { status: 503 });
  assert.equal(service.getPipeline("one"), pipeline);
  service.refreshedAt -= 120001;
  assert.throws(() => service.getPipeline("one"), { status: 503 });
  await assert.rejects(health.ready(), { status: 503 });
  get = async () => ({ data: [pipeline] });
  assert.deepEqual(await controller.reload(), { reloaded: true, count: 1 });
  get = async () => {
    throw { response: { status: 401 } };
  };
  await assert.rejects(service.refresh(), { status: 503 });
  assert.throws(() => service.getPipeline("one"), { status: 503 });
});

test("readiness requires a working stream and coherent configuration", async () => {
  const config = new ConfigService({ natsStream: "LOGS" });
  const broker = new NatsJetstreamService(config);
  const health = new HealthController(broker, {
    cacheStatus: () => ({ fresh: true }),
  });
  assert.equal(health.live().status, "ok");
  await assert.rejects(health.ready(), { status: 503 });
  broker.connection = { isClosed: () => false, isDraining: () => false };
  broker.jetstreamManager = {
    streams: {
      info: async () => {
        throw new Error("offline");
      },
    },
  };
  await assert.rejects(health.ready(), { status: 503 });
  broker.jetstreamManager.streams.info = async () => ({});
  assert.equal((await health.ready()).status, "ok");
  assert.throws(() => validateEnv({ NATS_USER: "unpaired" }));
  assert.throws(() => validateEnv({ PIPELINE_CONFIG_REFRESH_MS: "0" }));
  assert.throws(() => validateEnv({ PIPELINE_CONFIG_MAX_AGE_MS: "1" }));
  assert.throws(() => validateEnv({ LOG_EMAIL_HMAC_KEY: "short" }));
});

test("JSON date and heure preserve an explicit timezone, timestamp takes priority", async () => {
  const service = ingestor(
    rawPipeline("payments", { parser: { type: "json" } }),
    () => {},
  );
  const payload = {
    message: "date test",
    date: "2026-03-01",
    heure: "09:15:00+01:00",
  };
  const submit = (value) =>
    service.ingest("payments", { raw: JSON.stringify(value) }, {});
  const event = await submit(payload);
  assert.equal(event.normalizedLog.timestamp, "2026-03-01T08:15:00.000Z");
  const explicit = await submit({
    ...payload,
    timestamp: "2026-01-03T08:40:00Z",
  });
  assert.equal(explicit.normalizedLog.timestamp, "2026-01-03T08:40:00.000Z");
});

test("oversized Loki batches are refused before publication", async () => {
  let sent = 0;
  const service = ingestor(
    rawPipeline("loki", { parser: { type: "loki" } }),
    () => sent++,
  );
  const values = Array(500).fill(["1777689335000000000", "hello"]);
  const stream = { job: "x".repeat(3000) };
  await assert.rejects(
    service.ingest("loki", { streams: [{ stream, values }] }, {}),
    { status: 413 },
  );
  assert.equal(sent, 0);
});

test("a late refresh cannot re-enable a credential after a remote mutation", async (t) => {
  environment(t, { STORAGE_MANAGER_URL: "http://storage" });
  const { files: config } = await files(t);
  const old = rawPipeline("one");
  const current = { ...old, enabled: false };
  let unblock;
  const stalled = new Promise((resolve) => {
    unblock = resolve;
  });
  let calls = 0;
  const service = new PipelineService(config, {
    axiosRef: {
      get: async () => {
        if (++calls === 2) await stalled;
        return { data: [calls > 2 ? current : old] };
      },
      post: async () => ({ data: current }),
    },
  });
  await service.initFromFileOrRemote();
  const during = service.refresh();
  const revoke = service.setEnabled(old.id, false);
  await new Promise((resolve) => setImmediate(resolve));
  assert.throws(() => service.getPipeline(old.id), { status: 503 });
  unblock();
  await Promise.all([during, revoke]);
  assert.equal(service.getPipeline(old.id).enabled, false);
  assert.equal(calls, 3);
});

test("local global security defaults cannot implicitly turn an unconfigured source anonymous", async (t) => {
  environment(t, { STORAGE_MANAGER_URL: "", PIPELINE_CONFIG_URL: "" });
  const { dir, files: config } = await files(t);
  const seed = rawPipeline("one");
  delete seed.security;
  await writeFile(
    join(dir, "defaults.conf"),
    JSON.stringify({ defaults: { security: { mode: "none" } } }),
  );
  await writeFile(join(dir, "seed.json"), JSON.stringify(seed));
  const service = new PipelineService(config, {});
  await assert.rejects(service.initFromFileOrRemote(), { status: 503 });
  assert.equal(service.getPipeline("one"), undefined);
});

test("strict source policy is bound to the pipeline and cannot be changed by a log field", async (t) => {
  environment(t, { LOG_STRICT_SOURCES: "CHECKOUT, billing" });
  async function send(source) {
    const service = ingestor(
      rawPipeline(source, { parser: { type: "json" } }),
      () => {},
    );
    const raw = JSON.stringify({
      message: "test",
      source: "other",
      additional: "diagnostic",
      token: "discard",
    });
    return (await service.ingest(source, { raw }, {})).normalizedLog.context
      .extra;
  }
  assert.equal((await send("checkout")).additional, undefined);
  assert.equal((await send("billing")).additional, undefined);
  const ordinary = await send("other");
  assert.equal(ordinary.additional, "diagnostic");
  assert.equal(ordinary.token, undefined);
});
