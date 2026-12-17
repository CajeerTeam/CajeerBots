import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { randomBytes, randomUUID } from 'node:crypto';
import { ForbiddenException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import type { Principal } from '@cajeerbots/security';
import { BotAccountsService } from './bot-accounts.service.js';

// Real PostgreSQL persistence test: only the external provider verification is replaced.
describe('1.0.9 Bot Management: transactional provider credentials and runtime lifecycle', () => {
  const prisma = new PrismaService();
  const service = new BotAccountsService(prisma);
  const actor: Principal = { id: 'bot-management-e2e', type: 'system', scopes: ['*'] };
  const suffix = randomUUID().replaceAll('-', '');
  let communityId = '';
  let otherCommunityId = '';
  let accountId = '';
  const oldEncryptionKey = process.env.SECRETS_ENCRYPTION_KEY;

  beforeAll(async () => {
    process.env.SECRETS_ENCRYPTION_KEY = randomBytes(48).toString('base64url');
    vi.stubGlobal('fetch', async (url: string, init?: RequestInit) => {
      if (!String(url).startsWith('https://api.telegram.org/bot') || init?.redirect !== 'manual') throw Error('Unexpected provider request');
      return new Response(JSON.stringify({ ok: true, result: { id: 7009901, is_bot: true, username: 'verified_bot' } }), { status: 200 });
    });
    await prisma.$connect();
    const community = await prisma.community.create({ data: { slug: `botm-${suffix}`, title: 'Bot Management E2E', language: 'ru' } });
    const other = await prisma.community.create({ data: { slug: `botm-other-${suffix}`, title: 'Other community', language: 'ru' } });
    communityId = community.id;
    otherCommunityId = other.id;
  });
  afterAll(async () => {
    vi.unstubAllGlobals();
    if (accountId) await prisma.auditLog.deleteMany({ where: { resource: 'bot_account', resourceId: accountId } });
    await prisma.botAccount.deleteMany({ where: { communityId: { in: [communityId, otherCommunityId].filter(Boolean) } } });
    await prisma.secret.deleteMany({ where: { key: { startsWith: `bot.${communityId}.telegram.` } } });
    await prisma.community.deleteMany({ where: { id: { in: [communityId, otherCommunityId].filter(Boolean) } } });
    await prisma.$disconnect();
    if (oldEncryptionKey === undefined) delete process.env.SECRETS_ENCRYPTION_KEY;
    else process.env.SECRETS_ENCRYPTION_KEY = oldEncryptionKey;
  });

  it('creates a real encrypted secret and a disabled bot in one DB transaction, without exposing token', async () => {
    const original = `7009901:credential-${suffix}`;
    const created = await service.connect(communityId, { provider: 'telegram', mode: 'polling', token: original }, actor);
    accountId = created.id;
    expect(created.isActive).toBe(false);
    expect(created.externalId).toBe('7009901');
    expect(created.username).toBe('verified_bot');
    expect(JSON.stringify(created)).not.toContain(original);
    const stored = await prisma.botAccount.findUniqueOrThrow({ where: { id: accountId } });
    expect(stored.tokenRef).toMatch(new RegExp(`^secret:bot\\.${communityId}\\.telegram\\.[a-f0-9]{32}$`));
    const secret = await prisma.secret.findUniqueOrThrow({ where: { key: stored.tokenRef!.slice(7) } });
    expect(secret.ciphertext).not.toContain(original);
    const audit = await prisma.auditLog.findFirstOrThrow({ where: { resourceId: accountId, action: 'bot_account.connect' } });
    expect(JSON.stringify(audit)).not.toContain(original);
    await expect(service.connect(communityId, { provider: 'telegram', mode: 'polling', token: original }, actor)).rejects.toThrow();
  });

  it('enables/disables, validates identity when rotating, and switches credentials atomically', async () => {
    expect((await service.setActive(communityId, accountId, true, actor)).isActive).toBe(true);
    const before = await prisma.botAccount.findUniqueOrThrow({ where: { id: accountId } });
    const replacement = `7009901:new-${suffix}`;
    const result = await service.replaceCredentials(communityId, accountId, { token: replacement }, actor);
    expect(JSON.stringify(result)).not.toContain(replacement);
    const after = await prisma.botAccount.findUniqueOrThrow({ where: { id: accountId } });
    expect(after.tokenRef).not.toBe(before.tokenRef);
    expect(await prisma.secret.count({ where: { key: before.tokenRef!.slice(7) } })).toBe(0);
    expect(await prisma.secret.count({ where: { key: after.tokenRef!.slice(7) } })).toBe(1);
    expect(await prisma.auditLog.count({ where: { resourceId: accountId, action: 'bot_account.credentials.rotate' } })).toBe(1);
    expect((await service.setActive(communityId, accountId, false, actor)).isActive).toBe(false);
  });

  it('refuses credential rotation when the provider identity changes', async () => {
    const stored = await prisma.botAccount.findUniqueOrThrow({ where: { id: accountId } });
    const tokenRef = stored.tokenRef;
    vi.stubGlobal('fetch', async () => new Response(JSON.stringify({ ok: true, result: { id: 7009902, is_bot: true, username: 'different_bot' } }), { status: 200 }));
    try {
      await expect(service.replaceCredentials(communityId, accountId, { token: `wrong-owner-${suffix}` }, actor)).rejects.toThrow();
      expect((await prisma.botAccount.findUniqueOrThrow({ where: { id: accountId } })).tokenRef).toBe(tokenRef);
    } finally {
      vi.stubGlobal('fetch', async () => new Response(JSON.stringify({ ok: true, result: { id: 7009901, is_bot: true, username: 'verified_bot' } }), { status: 200 }));
    }
  });

  it('enforces platform admin and community boundaries even for valid credentials', async () => {
    const tenant: Principal = { id: 'scoped-operator', type: 'user', scopes: [`community:${communityId}`, 'bot_accounts:write'] };
    await expect(service.connect(communityId, { provider: 'telegram', mode: 'polling', token: 'token-forbidden' }, tenant)).rejects.toBeInstanceOf(ForbiddenException);
    await expect(service.replaceCredentials(otherCommunityId, accountId, { token: 'token-forbidden' }, actor)).rejects.toThrow();
    expect(await prisma.botAccount.count({ where: { communityId: otherCommunityId } })).toBe(0);
  });
});
