import type { BotProvider, BotMode } from '@cajeerbots/core';

export type VerifiedBot = { externalId: string; username: string | null };
export class CredentialVerificationError extends Error {
  readonly unavailable: boolean;
  constructor(message: string, unavailable = false) { super(message); this.name = 'CredentialVerificationError'; this.unavailable = unavailable; }
}
const MAX_PROVIDER_BYTES = 32768;

async function providerJson(fetcher: typeof fetch, url: string, init: RequestInit): Promise<{ status: number; data: any }> {
  let response: Response;
  try {
    response = await fetcher(url, { ...init, redirect: 'manual', signal: AbortSignal.timeout(8000) });
    if (response.status >= 300 && response.status < 400) throw new Error('Provider redirect refused');
    const chunks: Buffer[] = [];
    let size = 0;
    if (!response.body) throw new Error('Empty provider response');
    for await (const chunk of response.body) {
      size += chunk.byteLength;
      if (size > MAX_PROVIDER_BYTES) throw new Error('Provider response too large');
      chunks.push(Buffer.from(chunk));
    }
    if (response.status === 429 || response.status >= 500) throw new CredentialVerificationError('Провайдер временно недоступен', true);
    return { status: response.status, data: JSON.parse(Buffer.concat(chunks).toString('utf8')) };
  } catch (error) {
    if (error instanceof CredentialVerificationError) throw error;
    // Never include credential-bearing URL, authorization header or provider response in errors.
    throw new CredentialVerificationError('Не удалось проверить подключение к провайдеру', true);
  }
}

/** A successful response proves the token can authenticate with the actual provider. */
export async function verifyProviderIdentity(input: {
  provider: BotProvider; mode: BotMode; token: string; externalId?: string;
}, fetcher: typeof fetch = fetch): Promise<VerifiedBot> {
  if (input.token.length < 8 || input.token.length > 2048 || /[\s\x00-\x1f\x7f]/.test(input.token)) {
    throw new CredentialVerificationError('Некорректный формат токена');
  }
  if (input.provider === 'discord' && input.mode !== 'polling') {
    throw new CredentialVerificationError('Discord Gateway поддерживает только режим polling');
  }
  let identity: VerifiedBot;
  if (input.provider === 'telegram') {
    const { status, data } = await providerJson(fetcher, `https://api.telegram.org/bot${encodeURIComponent(input.token)}/getMe`, { method: 'GET' });
    if (status !== 200 || data?.ok !== true || data.result?.is_bot !== true || !data.result?.id) throw new CredentialVerificationError('Telegram отклонил токен бота');
    identity = { externalId: String(data.result.id), username: typeof data.result.username === 'string' ? data.result.username : null };
  } else if (input.provider === 'discord') {
    const { status, data } = await providerJson(fetcher, 'https://discord.com/api/v10/users/@me', { method: 'GET', headers: { authorization: `Bot ${input.token}`, accept: 'application/json' } });
    if (status !== 200 || !data?.id || !data?.bot) throw new CredentialVerificationError('Discord отклонил bot token');
    identity = { externalId: String(data.id), username: typeof data.username === 'string' ? data.username : null };
  } else if (input.provider === 'vk') {
    if (!input.externalId || !/^[1-9][0-9]{0,17}$/.test(input.externalId)) throw new CredentialVerificationError('Укажите числовой ID сообщества VK');
    const form = new URLSearchParams({ access_token: input.token, group_id: input.externalId, v: '5.199' });
    const method = input.mode === 'polling' ? 'groups.getLongPollServer' : 'groups.getCallbackServers';
    const { status, data } = await providerJson(fetcher, `https://api.vk.com/method/${method}`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: form.toString() });
    if (status !== 200 || data?.error || !data?.response) throw new CredentialVerificationError('VK отклонил токен или не разрешил выбранный режим');
    if (input.mode === 'polling' && (typeof data.response.server !== 'string' || typeof data.response.key !== 'string')) throw new CredentialVerificationError('У токена VK нет доступа к Long Poll');
    if (input.mode === 'webhook' && !Array.isArray(data.response.items)) throw new CredentialVerificationError('У токена VK нет доступа к Callback API');
    identity = { externalId: input.externalId, username: `VK ${input.externalId}` };
  } else {
    throw new CredentialVerificationError('Неизвестный провайдер');
  }
  if (input.externalId && input.externalId !== identity.externalId) throw new CredentialVerificationError('Токен принадлежит другому боту/сообществу');
  return identity;
}
