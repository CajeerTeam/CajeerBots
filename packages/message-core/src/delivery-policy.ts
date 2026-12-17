/** Explicit delivery semantics: a timeout is not proof that a provider rejected the message. */
export class ProviderSendError extends Error {
  override readonly name = 'ProviderSendError';
  readonly code: string;
  readonly retryable: boolean;
  readonly safeToRetry: boolean;
  readonly retryAfterMs: number;
  constructor(code: string, retryable: boolean, safeToRetry: boolean, retryAfterMs = 0) {
    super(code);
    this.code = code;
    this.retryable = retryable;
    this.safeToRetry = safeToRetry;
    this.retryAfterMs = retryAfterMs;
  }
}

/** RFC 9110 Retry-After (seconds or HTTP date), with a bounded delay. */
export function retryAfterMilliseconds(header: string | null, now = Date.now()): number {
  if (!header) return 0;
  const trimmed = header.trim();
  const seconds = /^\d+$/.test(trimmed) ? Number(trimmed) : NaN;
  const delay = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(trimmed) - now;
  return Number.isFinite(delay) ? Math.min(900_000, Math.max(0, Math.ceil(delay))) : 0;
}

export function retryPlan(
  provider: 'telegram' | 'vk' | 'discord',
  error: unknown,
  attempts: number,
  maxAttempts = 8,
  now = Date.now(),
): { status: 'failed' | 'dead'; availableAt: Date; reason: string } {
  const known = error instanceof ProviderSendError ? error : undefined;
  const canRetry = known ? known.retryable && known.safeToRetry : false;
  const exhausted = !Number.isInteger(attempts) || attempts >= maxAttempts;
  // VK messages.send is idempotent when random_id is derived from the durable message ID.
  // Telegram sendMessage has no idempotency key: timeout/5xx/unknown = manual reconciliation.
  const safe = provider === 'vk' ? known?.retryable ?? false : canRetry;
  const retry = !exhausted && safe;
  const exponentialMs = Math.min(300_000, (2 ** Math.min(16, Math.max(1, attempts))) * 1000);
  return {
    status: retry ? 'failed' : 'dead',
    availableAt: new Date(now + Math.max(exponentialMs, known?.retryAfterMs ?? 0)),
    reason: known?.code ?? 'PROVIDER_OUTCOME_UNKNOWN',
  };
}
