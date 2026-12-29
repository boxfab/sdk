/** Typed exception hierarchy for the BoxFab Native API SDK. */

import type { TemplateBuild } from "./types.js";

export class BoxFabError extends Error {
  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class BoxFabConfigError extends BoxFabError {}

export class BoxFabTransportError extends BoxFabError {
  readonly causeError?: unknown;

  constructor(message: string, causeError?: unknown) {
    super(message);
    this.causeError = causeError;
  }
}

export class BoxFabTerminalError extends BoxFabError {}

export class BoxFabBuildError extends BoxFabError {
  readonly build: TemplateBuild;
  readonly buildId: string;
  readonly templateName: string;
  readonly buildError: string | null;

  constructor(build: TemplateBuild) {
    const detail = build.error ?? "template build failed";
    super(`Template build ${build.build_id} (${build.template_name}) failed: ${detail}`);
    this.build = build;
    this.buildId = build.build_id;
    this.templateName = build.template_name;
    this.buildError = build.error;
  }
}

export class BoxFabApiError extends BoxFabError {
  readonly statusCode: number;
  readonly errorCode: string;
  readonly apiMessage: string;
  readonly responseBody: unknown;

  constructor(
    statusCode: number,
    message: string,
    errorCode = "api_error",
    responseBody: unknown = undefined,
  ) {
    super(`[${statusCode}] ${errorCode}: ${message}`);
    this.statusCode = statusCode;
    this.errorCode = errorCode;
    this.apiMessage = message;
    this.responseBody = responseBody;
  }
}

export class BoxFabAuthError extends BoxFabApiError {}
export class BoxFabForbiddenError extends BoxFabApiError {}
export class BoxFabNotFoundError extends BoxFabApiError {}
export class BoxFabConflictError extends BoxFabApiError {}
export class BoxFabValidationError extends BoxFabApiError {}
export class BoxFabServiceUnavailableError extends BoxFabApiError {}
export class BoxFabServerError extends BoxFabApiError {}

export function apiErrorFromResponse(
  statusCode: number,
  body: unknown,
  rawText = "",
): BoxFabApiError {
  let errorCode = "api_error";
  let message = rawText.trim() || `HTTP ${statusCode}`;

  if (body && typeof body === "object") {
    const rec = body as Record<string, unknown>;
    if (typeof rec.error === "string" && rec.error.trim().length > 0) {
      errorCode = rec.error.trim();
    }
    if (typeof rec.message === "string" && rec.message.trim().length > 0) {
      message = rec.message.trim();
    } else if (typeof rec.detail === "string" && rec.detail.trim().length > 0) {
      message = rec.detail.trim();
    }
  }

  switch (statusCode) {
    case 401:
      return new BoxFabAuthError(statusCode, message, errorCode, body);
    case 403:
      return new BoxFabForbiddenError(statusCode, message, errorCode, body);
    case 404:
      return new BoxFabNotFoundError(statusCode, message, errorCode, body);
    case 409:
      return new BoxFabConflictError(statusCode, message, errorCode, body);
    case 400:
    case 422:
      return new BoxFabValidationError(statusCode, message, errorCode, body);
    case 503:
      return new BoxFabServiceUnavailableError(statusCode, message, errorCode, body);
    default:
      if (statusCode >= 500) {
        return new BoxFabServerError(statusCode, message, errorCode, body);
      }
      return new BoxFabApiError(statusCode, message, errorCode, body);
  }
}
