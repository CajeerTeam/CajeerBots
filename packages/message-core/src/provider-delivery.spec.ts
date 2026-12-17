import { afterEach, describe, expect, it, vi } from 'vitest';
import { sendProviderMessage } from './provider-delivery.js';
import { ProviderSendError } from './delivery-policy.js';

afterEach(() => vi.unstubAllGlobals());
const json = (body: object, status = 200, headers?: Record<string, string>) => new Response(JSON.stringify(body), { status, headers });

describe('real provider HTTP requests', () => {
  it('uses the same persisted VK random_id after a transport failure', async () => {
    const requests: string[] = [];
    vi.stubGlobal('fetch', vi.fn(async (_url: string, opts: RequestInit) => {
      requests.push(String(opts.body));
      if (requests.length === 1) throw new Error('network interruption');
      return json({ response: 12345 });
    }));
    const data = { provider: 'vk' as const, token: 'test-secret', targetId: '123', text: 'message', id: 'durable-msg-id' };
    await expect(sendProviderMessage(data)).rejects.toMatchObject({ code: 'TRANSPORT_OUTCOME_UNKNOWN', retryable: true });
    await expect(sendProviderMessage(data)).resolves.toBe('12345');
    expect(new URLSearchParams(requests[0]).get('random_id')).toBe(new URLSearchParams(requests[1]).get('random_id'));
  });
  it('marks unknown Telegram outcomes as unsafe but retries confirmed 429', async () => {
    const data = { provider: 'telegram' as const, token: 'test', targetId: '123', text: 'hello' };
    vi.stubGlobal('fetch', vi.fn(async () => { throw new Error('broken pipe'); }));
    await expect(sendProviderMessage(data)).rejects.toMatchObject({ code: 'TRANSPORT_OUTCOME_UNKNOWN', safeToRetry: false });
    vi.stubGlobal('fetch', vi.fn(async () => json({ ok: false, error_code: 429, parameters: { retry_after: 12 } }, 429)));
    await expect(sendProviderMessage(data)).rejects.toMatchObject({ code: 'TELEGRAM_RATE_LIMIT', retryAfterMs: 12000 });
  });
  it('does not echo credentials or message text in errors', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => json({ error: { error_code: 5, error_msg: 'bad token' } }, 200)));
    const data = { provider: 'vk' as const, token: 'token-must-remain-private', targetId: '123', text: 'private message', id: 'persisted' };
    try { await sendProviderMessage(data); throw new Error('expected failure'); } catch (error) {
      expect(error).toBeInstanceOf(ProviderSendError);
      expect(String(error)).not.toContain(data.token);
      expect(String(error)).not.toContain(data.text);
    }
  });
});
