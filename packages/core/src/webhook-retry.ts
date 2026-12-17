/** Outgoing webhooks are at-least-once. The stable delivery ID enables receiver deduplication. */
export class WebhookHttpError extends Error {
  override readonly name = 'WebhookHttpError';
  readonly status: number;
  readonly retryAfterMs: number;
  constructor(status: number, retryAfterMs = 0) {
    super(`Webhook HTTP ${status}`);
    this.status = status;
    this.retryAfterMs = retryAfterMs;
  }
}

export function webhookRetryPlan(error: unknown, attempts: number, maxAttempts: number, now = Date.now()): {
  dead: boolean;
  availableAt: Date;
  reason: string;
} {
  const response = error instanceof WebhookHttpError ? error : undefined;
  const transient = !response || response.status === 408 || response.status === 409 || response.status === 425 || response.status === 429 || response.status >= 500;
  const dead = attempts >= maxAttempts || !transient;
  const backoff = Math.min(300_000, 2 ** Math.min(16, Math.max(1, attempts)) * 1000);
  return {
    dead,
    availableAt: new Date(now + Math.max(backoff, response?.retryAfterMs ?? 0)),
    reason: response?.message ?? (error instanceof Error ? error.name : 'WebhookDeliveryError'),
  };
}
