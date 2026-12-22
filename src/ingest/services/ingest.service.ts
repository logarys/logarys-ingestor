import {
  BadRequestException,
  ConflictException,
  Injectable,
  PayloadTooLargeException,
  ServiceUnavailableException,
} from "@nestjs/common";
import { createHash, randomUUID } from "node:crypto";
import type { Request } from "express";
import type { NormalizedLog } from "small-log-normalizer";
import { NatsJetstreamService } from "../../broker/services/nats-jetstream.service.js";
import type { PipelineConfig } from "../../pipelines/domain/pipeline-config.type.js";
import { IngestLogDto } from "../dto/ingest-log.dto.js";
import { EngineFactoryService } from "./engine-factory.service.js";
import { PipelineTokenService } from "./pipeline-token.service.js";
import { PipelineService } from "../../pipelines/services/pipeline.service.js";
import { redactLog } from "./redact-log.js";

interface Event {
  eventId: string;
  eventFingerprint: string;
  pipelineId: string;
  source: string;
  receivedAt: string;
  normalizedLog: NormalizedLog;
}

export interface IngestResult {
  accepted: true;
  eventId: string;
  pipelineId: string;
  subject: string;
  normalizedLog: NormalizedLog;
}

export interface IngestBatchResult {
  accepted: true;
  pipelineId: string;
  subject: string;
  count: number;
  eventIds: string[];
  normalizedLogs: NormalizedLog[];
}

function digest(value: unknown): string {
  const canonical = JSON.stringify(value, (_key, item) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((key) => [key, item[key]]),
        )
      : item,
  );
  return createHash("sha256").update(canonical).digest("hex");
}

@Injectable()
export class IngestService {
  public constructor(
    private readonly pipelineService: PipelineService,
    private readonly pipelineTokenService: PipelineTokenService,
    private readonly engineFactoryService: EngineFactoryService,
    private readonly natsJetstreamService: NatsJetstreamService,
  ) {}

  public async ingest(
    source: string,
    dto: IngestLogDto,
    request: Request,
  ): Promise<IngestResult | IngestBatchResult> {
    const pipeline = this.pipelineService.getPipeline(source);

    if (!pipeline) {
      throw new ConflictException(`Pipeline not found for source ${source}`);
    }
    if (!pipeline.enabled) {
      throw new ConflictException(`Pipeline ${pipeline.id} is disabled`);
    }
    this.pipelineTokenService.validate(request, pipeline);

    const key = request.headers?.["idempotency-key"] ?? dto.eventId;
    if (
      key !== undefined &&
      (typeof key !== "string" ||
        !/^[\x21-\x7e]{1,200}$/.test(key) ||
        (dto.eventId !== undefined && key !== dto.eventId))
    ) {
      throw new BadRequestException("Invalid or conflicting idempotency key");
    }

    const batch = dto.streams !== undefined;
    if (batch && dto.raw !== undefined) {
      throw new BadRequestException("Provide either raw or streams");
    }
    const rows = batch ? this.lokiRows(pipeline, dto) : [dto];
    const engine = this.engineFactoryService.create(pipeline);
    const occurrences = new Map<string, number>();
    const events: Event[] = rows.map((row, index) => {
      if (typeof row.raw !== "string" || !row.raw.trim()) {
        throw new BadRequestException("raw must be a non-empty string");
      }

      let normalizedLog: NormalizedLog;
      try {
        normalizedLog = redactLog(
          engine.normalize({
            raw: row.raw,
            source: row.source ?? pipeline.defaults?.source ?? pipeline.source,
            host: row.host ?? pipeline.defaults?.host,
            service: row.service ?? pipeline.defaults?.service,
            env: row.env ?? pipeline.defaults?.env,
            metadata: row.metadata,
          }),
          pipeline.source,
        );
      } catch {
        // Parser diagnostics may include the raw log.
        throw new BadRequestException(`Invalid log at index ${index}`);
      }

      // Never hash the generated normalization time. JSON event timestamps
      // and Loki nanoseconds are already retained in sanitized context.extra.
      const { timestamp: _time, ...content } = normalizedLog;
      const eventFingerprint = digest(content);
      const occurrence = occurrences.get(eventFingerprint) ?? 0;
      occurrences.set(eventFingerprint, occurrence + 1);
      const embedded =
        !batch && pipeline.parser.type === "json"
          ? normalizedLog.context.extra.eventId
          : undefined;
      const eventKey =
        key ??
        (typeof embedded === "string" &&
        embedded.length &&
        embedded.length <= 200
          ? embedded
          : undefined);
      const identity =
        eventKey !== undefined
          ? ["key", eventKey, batch ? index : null]
          : batch
            ? ["loki", eventFingerprint, occurrence]
            : ["unique", randomUUID()];

      return {
        pipelineId: pipeline.id,
        source: pipeline.source,
        eventId: digest([pipeline.id, ...identity]),
        eventFingerprint,
        receivedAt: new Date().toISOString(),
        normalizedLog,
      };
    });

    // Validate the entire batch before publishing its first row. A timeout
    // leaves one row in doubt, so callers should retry the unchanged request.
    const subject = pipeline.publish.subject;
    const eventIds: string[] = [];
    for (const event of events) {
      try {
        await this.natsJetstreamService.publish(subject, event, {
          "x-pipeline-id": pipeline.id,
          "x-source": pipeline.source,
          "x-log-level": event.normalizedLog.level,
          "Nats-Msg-Id": event.eventId + ":" + event.eventFingerprint,
        });
        eventIds.push(event.eventId);
      } catch {
        throw new ServiceUnavailableException({
          accepted: false,
          message: "Publication not confirmed",
          confirmedCount: eventIds.length,
          confirmedEventIds: eventIds,
          unconfirmedEventId: event.eventId,
          remaining: events.length - eventIds.length - 1,
        });
      }
    }

    if (batch) {
      return {
        accepted: true,
        pipelineId: pipeline.id,
        subject,
        count: events.length,
        eventIds,
        normalizedLogs: events.map((event) => event.normalizedLog),
      };
    }
    return {
      accepted: true,
      eventId: events[0].eventId,
      pipelineId: pipeline.id,
      subject,
      normalizedLog: events[0].normalizedLog,
    };
  }

  private lokiRows(
    pipeline: PipelineConfig,
    dto: IngestLogDto,
  ): IngestLogDto[] {
    if (!Array.isArray(dto.streams) || !dto.streams.length) {
      throw new BadRequestException("Loki push must contain streams");
    }
    const rows: IngestLogDto[] = [];
    let expandedBytes = 0;
    for (const [streamIndex, stream] of dto.streams.entries()) {
      if (!Array.isArray(stream?.values) || !stream.values.length) {
        throw new BadRequestException(`Invalid Loki stream ${streamIndex}`);
      }
      const labels = this.labels(stream.stream);
      // A stream's labels are repeated in every event and in the result.
      expandedBytes +=
        Buffer.byteLength(JSON.stringify(labels)) * stream.values.length;
      if (
        expandedBytes > 1024 * 1024 ||
        rows.length + stream.values.length > 1000
      ) {
        throw new PayloadTooLargeException(
          "Split this Loki push into smaller batches",
        );
      }
      for (const [rowIndex, value] of stream.values.entries()) {
        if (
          !Array.isArray(value) ||
          value.length < 2 ||
          value.length > 3 ||
          typeof value[0] !== "string" ||
          !/^\d{1,19}$/.test(value[0]) ||
          typeof value[1] !== "string" ||
          !value[1].trim()
        ) {
          throw new BadRequestException(
            `Invalid Loki row ${streamIndex}/${rowIndex}`,
          );
        }
        const [lokiTimestampNs, raw, extra] = value;
        rows.push({
          raw,
          source: labels.source ?? pipeline.defaults?.source ?? pipeline.source,
          host: labels.host ?? pipeline.defaults?.host,
          service: labels.service ?? pipeline.defaults?.service,
          env: labels.env ?? labels.environment ?? pipeline.defaults?.env,
          metadata: { ...this.labels(extra), ...labels, lokiTimestampNs },
        });
      }
    }
    return rows;
  }

  private labels(
    labels: Record<string, string> | undefined,
  ): Record<string, string> {
    if (labels === undefined) return {};
    if (
      !labels ||
      typeof labels !== "object" ||
      Array.isArray(labels) ||
      Object.values(labels).some((value) => typeof value !== "string")
    ) {
      throw new BadRequestException("Loki labels must be a string map");
    }
    return labels;
  }
}
