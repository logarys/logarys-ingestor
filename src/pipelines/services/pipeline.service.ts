import {
  BadRequestException,
  HttpException,
  BadGatewayException,
  ServiceUnavailableException,
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from "@nestjs/common";
import { HttpService } from "@nestjs/axios";
import { validatePipelineConfig } from "@logarys/pipeline-validator";
import process from "node:process";
import { PipelineConfig } from "../domain/pipeline-config.type.js";
import { PipelineConfigService } from "./pipeline-config.service.js";

@Injectable()
export class PipelineService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(PipelineService.name);
  private pipelines: Map<string, PipelineConfig> = new Map();
  private refreshTimer?: NodeJS.Timeout;
  private refreshInFlight?: Promise<void>;
  private refreshedAt?: number;
  private generation = 0;

  public constructor(
    private readonly pipelineConfigService: PipelineConfigService,
    private readonly http: HttpService,
  ) {}

  public async onModuleInit(): Promise<void> {
    this.logger.log("Loading pipeline configuration...");

    await this.initFromFileOrRemote();

    this.logger.log(
      `Pipeline configuration loaded successfully: ${this.pipelines.size} pipeline(s) in cache`,
    );

    this.startRefreshTimer();
  }
  public onModuleDestroy(): void {
    if (this.refreshTimer) {
      clearInterval(this.refreshTimer);
    }
  }

  public async initFromFileOrRemote(): Promise<void> {
    await this.pipelineConfigService.reload();
    const local = this.pipelineConfigService.getAll();
    if (!this.getStorageManagerUrl()) {
      this.setPipelines(local);
      return;
    }

    // Only an authenticated, well-formed, explicitly empty reply may seed a
    // fresh deployment. Never restore revoked credentials from a cache file.
    let remote = await this.fetchRemote();
    if (
      !remote.length &&
      local.length &&
      (await this.pipelineConfigService.canImportLocal())
    ) {
      await this.importToStorageManager(local);
      remote = await this.fetchRemote();
    }
    await this.installRemote(remote);
  }

  public cacheStatus() {
    const remote = Boolean(this.getStorageManagerUrl());
    const ageMs =
      this.refreshedAt === undefined ? null : Date.now() - this.refreshedAt;
    const maxAge = Number(process.env.PIPELINE_CONFIG_MAX_AGE_MS ?? 120000);
    return {
      configAgeMs: remote ? ageMs : null,
      fresh: !remote || (ageMs !== null && ageMs >= 0 && ageMs < maxAge),
    };
  }

  public getPipeline(source: string): PipelineConfig | undefined {
    if (!this.cacheStatus().fresh) {
      throw new ServiceUnavailableException("Pipeline configuration is stale");
    }
    return this.pipelines.get(source);
  }

  public getAllCached(): PipelineConfig[] {
    return [...this.pipelines.values()].sort((a, b) =>
      a.id.localeCompare(b.id),
    );
  }

  public async refresh(): Promise<void> {
    if (!this.getStorageManagerUrl()) {
      await this.pipelineConfigService.reload();
      this.setPipelines(this.pipelineConfigService.getAll());
      return;
    }
    if (this.refreshInFlight) return this.refreshInFlight;
    const generation = this.generation;
    this.refreshInFlight = this.fetchRemote()
      .then(async (remote) => {
        if (generation === this.generation) await this.installRemote(remote);
      })
      .finally(() => {
        this.refreshInFlight = undefined;
      });
    return this.refreshInFlight;
  }

  private async installRemote(pipelines: PipelineConfig[]): Promise<void> {
    this.setPipelines(pipelines);
    this.refreshedAt = Date.now();
    await this.pipelineConfigService.replacePipelines(pipelines);
  }

  public async createPipeline(
    pipeline: PipelineConfig,
  ): Promise<PipelineConfig> {
    const created = await this.postPipeline(pipeline);
    await this.refreshAfterMutation();
    return created;
  }

  public async updatePipeline(
    id: string,
    pipeline: PipelineConfig,
  ): Promise<PipelineConfig> {
    const updated = await this.putPipeline(id, { ...pipeline, id });
    await this.refreshAfterMutation();
    return updated;
  }

  public async setEnabled(
    id: string,
    enabled: boolean,
  ): Promise<PipelineConfig> {
    const updated = await this.postPipelineAction(
      id,
      enabled ? "enable" : "disable",
    );
    await this.refreshAfterMutation();
    return updated;
  }

  public async deletePipeline(id: string): Promise<void> {
    const url = this.getStorageManagerUrl();

    if (!url) {
      await this.pipelineConfigService.deletePipeline(id);
      await this.initFromFileOrRemote();
      return;
    }

    await this.storageMutation(() =>
      this.http.axiosRef.delete(`${url}/pipelines/${encodeURIComponent(id)}`, {
        headers: this.authHeaders(),
      }),
    );

    await this.refreshAfterMutation();
  }

  public async getGlobalConfig() {
    return this.pipelineConfigService.getGlobalConfig();
  }

  public async saveGlobalConfig(
    config: Parameters<PipelineConfigService["saveGlobalConfig"]>[0],
  ) {
    const saved = await this.pipelineConfigService.saveGlobalConfig(config);
    if (!this.getStorageManagerUrl())
      this.setPipelines(this.pipelineConfigService.getAll());
    return saved;
  }

  private startRefreshTimer(): void {
    if (!this.getStorageManagerUrl()) return;
    const refreshMs = Number.parseInt(
      process.env.PIPELINE_CONFIG_REFRESH_MS ?? "30000",
      10,
    );

    if (!Number.isFinite(refreshMs) || refreshMs <= 0) {
      return;
    }

    this.refreshTimer = setInterval(() => {
      this.refresh().catch((error: unknown) => {
        this.logger.error(
          `Unable to refresh pipeline configuration from storage-manager: ${this.formatError(error)}`,
        );
      });
    }, refreshMs);

    this.refreshTimer.unref?.();
  }

  private setPipelines(pipelines: PipelineConfig[]): void {
    const next = new Map<string, PipelineConfig>();
    const ids = new Set<string>();
    for (const pipeline of pipelines) {
      if (
        !pipeline?.id ||
        !pipeline.source ||
        next.has(pipeline.source) ||
        ids.has(pipeline.id)
      ) {
        this.refreshedAt = undefined;
        throw new ServiceUnavailableException(
          "Missing or duplicate pipeline identity",
        );
      }
      ids.add(pipeline.id);
      // MongoDB adds its own fields. Validate only the runtime document.
      const {
        id,
        source,
        enabled,
        parser,
        publish,
        security,
        defaults,
        mapping,
      } = pipeline;
      const runtime = this.compactDeep({
        id,
        source,
        enabled,
        parser,
        publish,
        security,
        defaults,
        mapping,
      });
      if (
        !security?.mode ||
        (security.mode !== "none" &&
          (typeof security.token !== "string" || !security.token.trim())) ||
        !validatePipelineConfig(runtime, {
          document: true,
          requireDocumentFields: true,
        }).valid
      ) {
        this.refreshedAt = undefined;
        throw new ServiceUnavailableException("Invalid pipeline configuration");
      }
      next.set(source, pipeline);
    }
    this.pipelines = next;
  }

  private async fetchRemote(): Promise<PipelineConfig[]> {
    try {
      const res = await this.http.axiosRef.get(
        `${this.getStorageManagerUrl()}/pipelines`,
        { headers: this.authHeaders(), timeout: 5000, maxRedirects: 0 },
      );
      return this.extractPipelines(res.data);
    } catch (error) {
      const status = (error as { response?: { status?: number } })?.response
        ?.status;
      if (
        status === 401 ||
        status === 403 ||
        error instanceof BadGatewayException
      ) {
        this.refreshedAt = undefined;
      }
      throw new ServiceUnavailableException(
        "Cannot refresh pipeline configuration",
      );
    }
  }

  private async importToStorageManager(
    pipelines: PipelineConfig[],
  ): Promise<void> {
    if (pipelines.length === 0) {
      return;
    }

    const storageManagerUrl = this.getStorageManagerUrl();

    if (!storageManagerUrl) {
      return;
    }

    const errors: string[] = [];

    for (const pipeline of pipelines) {
      const payload = this.toStorageManagerPipeline(pipeline);

      try {
        this.assertValidStorageManagerPipeline(
          payload,
          `local file import for pipeline ${pipeline.id}`,
        );

        await this.http.axiosRef.post(
          `${storageManagerUrl}/pipelines`,
          payload,
          {
            headers: this.authHeaders(),
          },
        );
      } catch (error) {
        errors.push(`${pipeline.id}: ${this.formatError(error)}`);
      }
    }

    if (errors.length > 0) {
      const message = `Unable to import local pipeline configuration to storage-manager. Attempts failed: ${errors.join(" | ")}`;
      this.logger.error(message);
      throw new Error(message);
    }
  }

  private async postPipeline(
    pipeline: PipelineConfig,
  ): Promise<PipelineConfig> {
    const url = this.getStorageManagerUrl();
    const payload = this.toStorageManagerPipeline(pipeline);

    if (!url) {
      const saved = await this.pipelineConfigService.savePipeline(payload);
      this.setPipelines(this.pipelineConfigService.getAll());
      return saved;
    }

    this.assertValidStorageManagerPipeline(
      payload,
      `create pipeline ${pipeline.id}`,
    );

    const res = await this.storageMutation(() =>
      this.http.axiosRef.post(`${url}/pipelines`, payload, {
        headers: this.authHeaders(),
      }),
    );

    return res.data as PipelineConfig;
  }

  private async putPipeline(
    id: string,
    pipeline: PipelineConfig,
  ): Promise<PipelineConfig> {
    const url = this.getStorageManagerUrl();
    const payload = this.toStorageManagerPipeline(pipeline);

    if (!url) {
      const saved = await this.pipelineConfigService.savePipeline(payload);
      this.setPipelines(this.pipelineConfigService.getAll());
      return saved;
    }

    this.assertValidStorageManagerPipeline(payload, `update pipeline ${id}`);

    const res = await this.storageMutation(() =>
      this.http.axiosRef.put(
        `${url}/pipelines/${encodeURIComponent(id)}`,
        payload,
        {
          headers: this.authHeaders(),
        },
      ),
    );

    return res.data as PipelineConfig;
  }

  private async postPipelineAction(
    id: string,
    action: "enable" | "disable",
  ): Promise<PipelineConfig> {
    const url = this.getStorageManagerUrl();

    if (!url) {
      const saved = await this.pipelineConfigService.setEnabled(
        id,
        action === "enable",
      );
      this.setPipelines(this.pipelineConfigService.getAll());
      return saved;
    }

    const res = await this.storageMutation(() =>
      this.http.axiosRef.post(
        `${url}/pipelines/${encodeURIComponent(id)}/${action}`,
        {},
        { headers: this.authHeaders() },
      ),
    );

    return res.data as PipelineConfig;
  }

  private async storageMutation<T>(operation: () => Promise<T>): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      const status = (error as { response?: { status?: number } })?.response
        ?.status;
      if (
        status === 400 ||
        status === 404 ||
        status === 409 ||
        status === 422
      ) {
        throw new HttpException(
          "Storage manager rejected the pipeline operation",
          status,
        );
      }
      this.generation++;
      this.refreshedAt = undefined;
      if (status === 429 || status === 503 || status === undefined) {
        throw new ServiceUnavailableException("Storage manager is unavailable");
      }
      throw new BadGatewayException("Storage manager request failed");
    }
  }

  private async refreshAfterMutation(): Promise<void> {
    if (!this.getStorageManagerUrl()) return;
    // A GET started before this mutation cannot confirm the new permissions.
    this.generation++;
    this.refreshedAt = undefined;
    if (this.refreshInFlight) await this.refreshInFlight.catch(() => undefined);
    await this.refresh();
  }

  private validatePipelineDocumentForStorage(
    pipeline: PipelineConfig,
    context: string,
  ): PipelineConfig {
    const documentErrors: string[] = [];

    if (!pipeline.id || typeof pipeline.id !== "string") {
      documentErrors.push("$.id: id is required and must be a string");
    }

    if (!pipeline.source || typeof pipeline.source !== "string") {
      documentErrors.push("$.source: source is required and must be a string");
    }

    if (typeof pipeline.enabled !== "boolean") {
      documentErrors.push(
        "$.enabled: enabled is required and must be a boolean",
      );
    }

    const runtimeConfig = {
      parser: pipeline.parser,
      mapping: pipeline.mapping,
      defaults: {
        ...(pipeline.defaults ?? {}),
        source: pipeline.defaults?.source ?? pipeline.source,
      },
      publish: pipeline.publish ?? {
        subject: `logs.${pipeline.source}.normalized`,
      },
      security: pipeline.security,
    };

    const validation = validatePipelineConfig(this.compactDeep(runtimeConfig));

    const validationErrors = validation.valid
      ? []
      : validation.errors.map((error) => `${error.path}: ${error.message}`);

    const errors = [...documentErrors, ...validationErrors];

    if (errors.length > 0) {
      const message = `Invalid pipeline configuration before storage-manager import (${context}). errors: ${errors.join(
        " | ",
      )}`;

      this.logger.error(message);

      throw new BadRequestException(message);
    }

    return pipeline;
  }

  private assertValidStorageManagerPipeline(
    pipeline: PipelineConfig,
    context: string,
  ): void {
    const result = validatePipelineConfig(pipeline, {
      document: true,
      requireDocumentFields: true,
    });

    if (result.valid) {
      return;
    }

    const errors = result.errors
      .map((issue) => `${issue.path}: ${issue.message}`)
      .join(" | ");

    const warnings = result.warnings
      .map((issue) => `${issue.path}: ${issue.message}`)
      .join(" | ");

    const message = [
      `Invalid pipeline configuration before storage-manager import (${context})`,
      errors ? `errors: ${errors}` : null,
      warnings ? `warnings: ${warnings}` : null,
    ]
      .filter(Boolean)
      .join(". ");

    this.logger.error(message);
    throw new BadRequestException(message);
  }

  private toStorageManagerPipeline(pipeline: PipelineConfig): PipelineConfig {
    if (
      !pipeline.security?.mode ||
      (pipeline.security.mode !== "none" && !pipeline.security.token?.trim())
    ) {
      throw new BadRequestException(
        "Explicit pipeline security configuration is required",
      );
    }
    const parser = pipeline.parser as PipelineConfig["parser"] & {
      regex?: string;
    };

    const parserPattern = parser.pattern ?? parser.regex;

    const nextParser: PipelineConfig["parser"] = {
      type: parser.type,
    };

    if (parserPattern) {
      nextParser.pattern = parserPattern;
    }

    const defaults = this.compactObject({
      source: pipeline.defaults?.source ?? pipeline.source,
      host: pipeline.defaults?.host,
      service: pipeline.defaults?.service,
      env:
        pipeline.defaults?.env ??
        (
          pipeline.defaults as
            (PipelineConfig["defaults"] & { environment?: string }) | undefined
        )?.environment,
    });

    const payload = this.compactObject({
      id: pipeline.id,
      source: pipeline.source,
      enabled: pipeline.enabled,
      parser: nextParser,
      mapping: pipeline.mapping
        ? this.compactDeep(pipeline.mapping)
        : undefined,
      defaults,
      publish: {
        subject:
          pipeline.publish?.subject ?? `logs.${pipeline.source}.normalized`,
      },
      security: this.compactDeep({
        mode: pipeline.security.mode,
        token: pipeline.security?.token,
      }),
    }) as PipelineConfig;

    return this.validatePipelineDocumentForStorage(
      payload,
      `pipeline ${pipeline.id ?? pipeline.source}`,
    );
  }

  private compactObject<T extends Record<string, unknown>>(
    payload: T,
  ): Partial<T> {
    return Object.fromEntries(
      Object.entries(payload).filter(([, value]) => value !== undefined),
    ) as Partial<T>;
  }

  private compactDeep<T>(value: T): T {
    if (Array.isArray(value)) {
      return value.map((item) => this.compactDeep(item)) as T;
    }

    if (value && typeof value === "object") {
      return Object.fromEntries(
        Object.entries(value as Record<string, unknown>)
          .filter(([, item]) => item !== undefined)
          .map(([key, item]) => [key, this.compactDeep(item)]),
      ) as T;
    }

    return value;
  }

  private getStorageManagerUrl(): string | null {
    const url =
      process.env.STORAGE_MANAGER_URL ?? process.env.PIPELINE_CONFIG_URL;

    if (!url) {
      return null;
    }

    return url.replace(/\/+$/, "");
  }

  private authHeaders(): Record<string, string> {
    const token =
      process.env.STORAGE_MANAGER_API_TOKEN ??
      process.env.INGESTOR_API_TOKEN ??
      process.env.API_TOKEN;

    if (!token) {
      return {};
    }

    return {
      Authorization: `Bearer ${token}`,
    };
  }

  private extractPipelines(payload: unknown): PipelineConfig[] {
    if (Array.isArray(payload)) {
      return payload as PipelineConfig[];
    }

    if (!payload || typeof payload !== "object") {
      throw new BadGatewayException("Invalid pipeline configuration response");
    }

    const candidate = payload as {
      pipelines?: unknown;
      items?: unknown;
      data?: unknown;
    };

    if (Array.isArray(candidate.pipelines)) {
      return candidate.pipelines as PipelineConfig[];
    }

    if (Array.isArray(candidate.items)) {
      return candidate.items as PipelineConfig[];
    }

    if (Array.isArray(candidate.data)) {
      return candidate.data as PipelineConfig[];
    }

    throw new BadGatewayException("Invalid pipeline configuration response");
  }

  private formatError(error: unknown): string {
    if (error instanceof Error) {
      return error.message;
    }

    return String(error);
  }
}
