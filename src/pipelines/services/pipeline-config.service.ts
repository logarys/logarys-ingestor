import {
  Injectable,
  Logger,
  NotFoundException,
  OnModuleInit,
} from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import { constants, promises as fs } from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import type {
  GlobalPipelinesConfig,
  PipelineConfig,
} from "../domain/pipeline-config.type.js";

@Injectable()
export class PipelineConfigService implements OnModuleInit {
  private readonly logger = new Logger(PipelineConfigService.name);
  private globalConfig: GlobalPipelinesConfig = { defaults: {} };
  private pipelines = new Map<string, PipelineConfig>();
  private lastSnapshot?: string;

  public constructor(private readonly configService: ConfigService) {}

  public async onModuleInit(): Promise<void> {
    await this.reload();
  }

  public async reload(): Promise<void> {
    const globalFile = this.configService.get<string>("confFile", {
      infer: true,
    })!;
    const pipelinesDir = this.configService.get<string>("confPipelinesDir", {
      infer: true,
    })!;

    await this.assertWritableDirectory(
      path.dirname(globalFile),
      "Global config directory",
    );

    await this.assertWritableDirectory(
      pipelinesDir,
      "Pipelines config directory",
    );

    this.globalConfig = await this.readJsonFile<GlobalPipelinesConfig>(
      globalFile,
      { defaults: {} },
    );

    const entries = await fs.readdir(pipelinesDir, { withFileTypes: true });
    const next = new Map<string, PipelineConfig>();

    for (const entry of entries) {
      if (!entry.isFile() || !entry.name.endsWith(".json")) {
        continue;
      }

      const filename = path.join(pipelinesDir, entry.name);
      const pipeline = await this.readJsonFile<PipelineConfig | null>(
        filename,
        null,
      );
      if (!pipeline) {
        continue;
      }

      next.set(pipeline.id, this.mergeWithGlobalDefaults(pipeline));
    }

    this.pipelines = next;
    this.logger.log(`Loaded ${this.pipelines.size} pipeline(s)`);
  }

  public getGlobalConfig(): GlobalPipelinesConfig {
    return this.globalConfig;
  }

  public getAll(): PipelineConfig[] {
    return [...this.pipelines.values()].sort((a, b) =>
      a.id.localeCompare(b.id),
    );
  }

  public getById(id: string): PipelineConfig {
    const pipeline = this.pipelines.get(id);
    if (!pipeline) {
      throw new NotFoundException(`Pipeline ${id} not found`);
    }
    return pipeline;
  }

  public getBySource(source: string): PipelineConfig {
    const pipeline = this.getAll().find((item) => item.source === source);
    if (!pipeline) {
      throw new NotFoundException(`Pipeline for source ${source} not found`);
    }
    return pipeline;
  }

  public async saveGlobalConfig(
    config: GlobalPipelinesConfig,
  ): Promise<GlobalPipelinesConfig> {
    const globalFile = this.configService.get<string>("confFile", {
      infer: true,
    })!;
    await this.writeJsonFile(globalFile, config);
    await this.reload();
    return this.globalConfig;
  }

  public async savePipeline(pipeline: PipelineConfig): Promise<PipelineConfig> {
    const pipelinesDir = this.configService.get<string>("confPipelinesDir", {
      infer: true,
    })!;
    const filepath = path.join(
      pipelinesDir,
      `${this.safeFilename(pipeline.id)}.json`,
    );
    await this.writeJsonFile(filepath, pipeline);
    await this.reload();
    return this.getById(pipeline.id);
  }

  public async setEnabled(
    id: string,
    enabled: boolean,
  ): Promise<PipelineConfig> {
    const current = this.getById(id);
    return this.savePipeline({ ...current, enabled });
  }

  public async deletePipeline(id: string): Promise<void> {
    const pipelinesDir = this.configService.get<string>("confPipelinesDir", {
      infer: true,
    })!;
    const filepath = path.join(pipelinesDir, `${this.safeFilename(id)}.json`);
    await fs.rm(filepath, { force: true });
    await this.reload();
  }

  private safeFilename(value: string): string {
    return encodeURIComponent(value);
  }

  private mergeWithGlobalDefaults(pipeline: PipelineConfig): PipelineConfig {
    const defaults = this.globalConfig.defaults;

    return {
      ...defaults,
      ...pipeline,
      parser: {
        ...(defaults.parser ?? {}),
        ...(pipeline.parser ?? {}),
      },
      defaults: {
        ...(defaults.defaults ?? {}),
        ...(pipeline.defaults ?? {}),
      },
      publish: {
        ...(defaults.publish ?? {}),
        ...(pipeline.publish ?? {}),
      },
      // Anonymous access must be opted into on the individual pipeline.
      security: pipeline.security,
    } as PipelineConfig;
  }

  private async readJsonFile<T>(filepath: string, fallback: T): Promise<T> {
    try {
      const content = await fs.readFile(filepath, "utf8");
      return JSON.parse(content) as T;
    } catch (error: unknown) {
      if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
        return fallback;
      }
      throw error;
    }
  }

  private async writeJsonFile(
    filepath: string,
    payload: unknown,
  ): Promise<void> {
    const data = JSON.stringify(payload, null, 2) + "\n";
    try {
      const current = await fs.lstat(filepath);
      if (
        current.isFile() &&
        (current.mode & 0o077) === 0 &&
        (await fs.readFile(filepath, "utf8")) === data
      )
        return;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    const temp = path.join(path.dirname(filepath), "." + randomUUID() + ".tmp");
    try {
      await fs.writeFile(temp, data, { mode: 0o600, flag: "wx" });
      await fs.rename(temp, filepath);
    } finally {
      await fs.rm(temp, { force: true });
    }
  }

  private get syncMarker(): string {
    return path.join(
      this.configService.getOrThrow<string>("confPipelinesDir"),
      ".remote-synced",
    );
  }

  public async canImportLocal(): Promise<boolean> {
    if (process.env.PIPELINE_IMPORT_LOCAL_ON_EMPTY !== "true") return false;
    try {
      await fs.lstat(this.syncMarker);
      return false;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return true;
      throw error;
    }
  }

  public async replacePipelines(pipelines: PipelineConfig[]): Promise<void> {
    const cleaned = pipelines.map((pipeline) => this.toFilePipeline(pipeline));
    const snapshot = JSON.stringify(cleaned);
    if (this.lastSnapshot === snapshot) return;

    const dir = this.configService.getOrThrow<string>("confPipelinesDir");
    await this.assertWritableDirectory(dir, "Pipelines config directory");
    const entries = await fs.readdir(dir, { withFileTypes: true });
    const wanted = new Set<string>();
    // A mirror is never eligible for a seed import on subsequent restarts.
    await this.writeJsonFile(this.syncMarker, true);
    for (const pipeline of cleaned) {
      const filename = this.safeFilename(pipeline.source) + ".json";
      wanted.add(filename);
      await this.writeJsonFile(path.join(dir, filename), pipeline);
    }
    for (const entry of entries) {
      if (
        entry.isFile() &&
        entry.name.endsWith(".json") &&
        !wanted.has(entry.name)
      ) {
        await fs.rm(path.join(dir, entry.name), { force: true });
      }
    }
    this.pipelines = new Map(
      cleaned.map((pipeline) => [pipeline.id, pipeline]),
    );
    this.lastSnapshot = snapshot;
  }

  private toFilePipeline(pipeline: PipelineConfig): PipelineConfig {
    const { _id, createdAt, updatedAt, ...cleaned } =
      pipeline as PipelineConfig & {
        _id?: unknown;
        createdAt?: unknown;
        updatedAt?: unknown;
      };

    return cleaned;
  }
  private async assertWritableDirectory(
    directory: string,
    label: string,
  ): Promise<void> {
    let stat;

    try {
      stat = await fs.stat(directory);
    } catch (error: unknown) {
      if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
        throw new Error(
          `${label} does not exist: ${directory}. Create it and make it writable by the ingestor container.`,
        );
      }

      throw new Error(
        `Unable to access ${label}: ${directory}. ${this.formatFileError(error)}`,
      );
    }

    if (!stat.isDirectory()) {
      throw new Error(`${label} is not a directory: ${directory}`);
    }

    try {
      await fs.access(directory, constants.R_OK | constants.W_OK);
    } catch (error: unknown) {
      throw new Error(
        `${label} is not readable/writable by the ingestor container: ${directory}. ${this.formatFileError(error)}`,
      );
    }
  }

  private formatFileError(error: unknown): string {
    if (error instanceof Error) {
      return error.message;
    }

    return String(error);
  }
}
