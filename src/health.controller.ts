import { Controller, Get, ServiceUnavailableException } from "@nestjs/common";
import { NatsJetstreamService } from "./broker/services/nats-jetstream.service.js";
import { PipelineService } from "./pipelines/services/pipeline.service.js";

@Controller("health")
export class HealthController {
  constructor(
    private readonly broker: NatsJetstreamService,
    private readonly pipelines: PipelineService,
  ) {}

  @Get("live")
  live() {
    return { status: "ok" };
  }

  @Get("ready")
  async ready() {
    const jetstream = await this.broker.isReady();
    const cache = this.pipelines.cacheStatus();
    const state = { jetstream, ...cache };
    if (!jetstream || !cache.fresh) {
      throw new ServiceUnavailableException({
        status: "unavailable",
        ...state,
      });
    }
    return { status: "ok", ...state };
  }
}
