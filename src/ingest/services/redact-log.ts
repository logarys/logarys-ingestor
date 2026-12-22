import { createHmac } from "node:crypto";
import type { NormalizedLog } from "small-log-normalizer";

const MASK = "[redacted]";
const privateField =
  /password|passwd|passphrase|secret|authorization|apikey|cookie|token|credential|privatekey|signature|sessionid|^headers$|^args$|^arguments$|^params$|^body$|^html$|^content$|^raw$|^payload$|^request$|^response$|mailbody|cardnumber|paymentmethod|^pan$|^cvc$|^cvv$|^iban$|^clientip$|^billingdetails$/;
const strictFields = new Set(
  [
    "date",
    "time",
    "heure",
    "timestamp",
    "level",
    "message",
    "source",
    "host",
    "service",
    "env",
    "domain",
    "functionalDomain",
    "domaine",
    "domaineFonctionnel",
    "email",
    "file",
    "fichier",
    "phpFile",
    "fichierPhp",
    "data",
    "trace",
    "stack",
    "exception",
    "error",
    "errorType",
    "errorCode",
    "type",
    "code",
    "line",
    "class",
    "function",
    "method",
    "status",
    "statusCode",
    "reason",
    "durationMs",
    "id",
    "eventId",
    "eventType",
    "traceId",
    "requestId",
    "correlationId",
    "orderId",
    "customerId",
    "lokiTimestampNs",
    "userId",
    "useCase",
    "action",
    "result",
    "operation",
    "direction",
    "count",
    "success",
  ].map((key) => key.toLowerCase()),
);

function maskEmail(value: string): string {
  const key = process.env.LOG_EMAIL_HMAC_KEY;
  if (!key) return MASK;
  return (
    "email:" +
    createHmac("sha256", key)
      .update(value.toLowerCase())
      .digest("hex")
      .slice(0, 32)
  );
}

function text(value: string): string {
  // Avoid duplicating an entire structured record when the parser falls back
  // to the input line as a message. Never echo a malformed credential block.
  if (/^\s*[\[{]/.test(value) && /["']\s*:/.test(value)) return MASK;
  const scrubbed = value
    .replace(
      /\b(?:authorization|cookie|set-cookie|x-token|password|passwd|secret|(?:api[-_]?)?key|[\w-]{0,48}token|args|body|payload)\b["']?\s*[:=][^\n]*/gi,
      MASK,
    )
    .replace(
      /\b(?:Bearer|Basic)\s+\S+|\b(?:sk|rk)_(?:live|test)_\w+|\bwhsec_\w+/gi,
      MASK,
    )
    .replace(/(\w{1,20}:\/\/)[^\s/@]+@/g, "$1[redacted]@");
  return scrubbed.includes("@")
    ? scrubbed.replace(
        /[^\s<>()[\],;"'@:=]{1,128}@[^\s<>()[\],;"'@]{1,255}/g,
        maskEmail,
      )
    : scrubbed;
}

function clean(value: unknown, strict: boolean, depth = 0): unknown {
  if (depth > 12) return MASK;
  if (typeof value === "string") return text(value);
  if (Array.isArray(value))
    return value.map((item) => clean(item, strict, depth + 1));
  if (!value || typeof value !== "object") return value;

  const entries: [string, unknown][] = [];
  for (const [key, item] of Object.entries(value)) {
    const field = key.toLowerCase().replace(/[^a-z0-9]/g, "");
    if (
      privateField.test(field) ||
      key.includes("@") ||
      key.startsWith("$") ||
      key === "__proto__"
    )
      continue;
    if (strict && !strictFields.has(field)) continue;
    if (["trace", "stack"].includes(field) && typeof item === "string")
      continue;
    entries.push([
      key,
      field.includes("email") && typeof item === "string"
        ? maskEmail(item)
        : clean(item, strict, depth + 1),
    ]);
  }
  return Object.fromEntries(entries);
}

export function redactLog(log: NormalizedLog, source: string): NormalizedLog {
  const { raw: _raw, extra, ...context } = log.context;
  // Match only the configured pipeline source, never client-supplied labels.
  const strict = (process.env.LOG_STRICT_SOURCES ?? "")
    .split(",")
    .some((name) => name.trim().toLowerCase() === source.toLowerCase());
  return {
    ...log,
    message: text(log.message),
    host: text(log.host),
    source: text(log.source),
    context: {
      ...context,
      ...(context.service && { service: text(context.service) }),
      ...(context.env && { env: text(context.env) }),
      extra: clean(extra, strict) as Record<string, unknown>,
    },
  };
}
