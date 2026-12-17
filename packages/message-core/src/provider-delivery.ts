import { createHash, randomInt } from 'node:crypto';
import { renderProviderButtons, type MessageProvider } from './buttons.js';
import { ProviderSendError, retryAfterMilliseconds } from './delivery-policy.js';

export interface ProviderMessage {
  provider: MessageProvider;
  token: string;
  targetId: string;
  text: string;
  buttons?: unknown;
  /** Stable persisted outbound message ID. Required for VK crash-safe retries. */
  id?: string;
}

/** A single provider transport used by the bot runtime and outbound worker. */
export async function sendProviderMessage(message: ProviderMessage): Promise<string> {
  const { provider, token, targetId, text, buttons, id } = message;
  if (!token || !targetId || !text) throw new ProviderSendError('INVALID_MESSAGE', false, true);
  let response: Response;
  try {
    if (provider === 'telegram') {
      const markup = renderProviderButtons('telegram', buttons);
      response = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
        method: 'POST', signal: AbortSignal.timeout(10_000), redirect: 'error',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ chat_id: targetId, text, disable_web_page_preview: true, ...(markup ? { reply_markup: markup } : {}) }),
      });
    } else if (provider === 'vk') {
      const params = new URLSearchParams({ access_token: token, v: '5.199', peer_id: targetId,
        random_id: String(id ? stableVkRandomId(id) : randomInt(1, 2147483648)), message: text });
      const keyboard = renderProviderButtons('vk', buttons);
      if (keyboard) params.set('keyboard', JSON.stringify(keyboard));
      response = await fetch('https://api.vk.com/method/messages.send', {
        method: 'POST', signal: AbortSignal.timeout(10_000), redirect: 'error', body: params,
      });
    } else {
      if (!/^\d{1,22}$/.test(targetId)) throw new ProviderSendError('INVALID_DISCORD_CHANNEL', false, true);
      const components = renderProviderButtons('discord', buttons);
      response = await fetch(`https://discord.com/api/v10/channels/${targetId}/messages`, {
        method: 'POST', signal: AbortSignal.timeout(10_000), redirect: 'error',
        headers: { authorization: `Bot ${token}`, 'content-type': 'application/json' },
        body: JSON.stringify({ content: text, allowed_mentions: { parse: [] }, ...(components ? { components } : {}) }),
      });
    }
  } catch (error) {
    if (error instanceof ProviderSendError) throw error;
    throw new ProviderSendError('TRANSPORT_OUTCOME_UNKNOWN', provider === 'vk', provider === 'vk');
  }

  const body: unknown = await response.json().catch(() => undefined);
  const payload = isRecord(body) ? body : {};
  const apiError = isRecord(payload.error) ? payload.error : {};
  const retryAfter = Math.max(
    retryAfterMilliseconds(response.headers.get('retry-after')),
    safeSeconds(isRecord(payload.parameters) ? payload.parameters.retry_after : undefined),
    safeSeconds(payload.retry_after),
  );
  if (provider === 'telegram') {
    const result = isRecord(payload.result) ? payload.result : {};
    if (response.ok && payload.ok === true && Number.isSafeInteger(result.message_id) && Number(result.message_id) > 0) return String(result.message_id);
    if (response.status === 429 || payload.error_code === 429) throw new ProviderSendError('TELEGRAM_RATE_LIMIT', true, true, retryAfter);
    if (response.status >= 400 && response.status < 500) throw new ProviderSendError(`TELEGRAM_HTTP_${response.status}`, false, true);
    // A Telegram 5xx or malformed success may have been delivered despite the response.
    throw new ProviderSendError('TELEGRAM_OUTCOME_UNKNOWN', false, false);
  }
  if (provider === 'vk') {
    if (response.ok && Number.isSafeInteger(payload.response) && Number(payload.response) > 0) return String(payload.response);
    const code = Number(apiError.error_code);
    if (response.status === 429 || [6, 9, 10].includes(code) || response.status >= 500) {
      throw new ProviderSendError('VK_RATE_LIMIT_OR_UNAVAILABLE', true, true, retryAfter);
    }
    if (!response.ok || Object.keys(apiError).length) throw new ProviderSendError(`VK_REJECTED_${code || response.status}`, false, true);
    throw new ProviderSendError('VK_INVALID_RESPONSE', true, true);
  }
  if (response.ok && typeof payload.id === 'string' && payload.id) return payload.id;
  if (response.status === 429) throw new ProviderSendError('DISCORD_RATE_LIMIT', true, true, retryAfter);
  if (response.status >= 400 && response.status < 500) throw new ProviderSendError(`DISCORD_HTTP_${response.status}`, false, true);
  throw new ProviderSendError('DISCORD_OUTCOME_UNKNOWN', false, false);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function safeSeconds(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? Math.min(900_000, Math.ceil(value * 1000)) : 0;
}
function stableVkRandomId(id: string): number {
  return createHash('sha256').update(id).digest().readUInt32BE(0) % 2147483647 + 1;
}
