import { ForbiddenException, Injectable } from "@nestjs/common";
import { timingSafeEqual } from "node:crypto";
import type { Request } from "express";
import type { PipelineConfig } from "../../pipelines/domain/pipeline-config.type.js";

@Injectable()
export class PipelineTokenService {
  public validate(request: Request, pipeline: PipelineConfig): void {
    const security = pipeline.security;
    if (!security || !["header", "query", "none"].includes(security.mode)) {
      throw new ForbiddenException(
        "An explicit pipeline security mode is required",
      );
    }

    if (security.mode === "none") {
      return;
    }

    const expectedToken = security.token;
    if (typeof expectedToken !== "string" || !expectedToken.trim()) {
      throw new ForbiddenException("Pipeline token is not configured");
    }

    const receivedToken =
      security.mode === "header"
        ? this.getHeaderToken(request)
        : this.getQueryToken(request);

    if (
      !receivedToken ||
      Buffer.byteLength(receivedToken) !== Buffer.byteLength(expectedToken) ||
      !timingSafeEqual(Buffer.from(receivedToken), Buffer.from(expectedToken))
    ) {
      throw new ForbiddenException("Invalid pipeline token");
    }
  }

  private getHeaderToken(request: Request): string | undefined {
    const value = request.headers["x-token"];
    return Array.isArray(value) ? value[0] : value;
  }

  private getQueryToken(req: Request): string | undefined {
    const token = req.query.token;

    if (typeof token === "string") {
      return token;
    }

    return undefined;
  }
}
