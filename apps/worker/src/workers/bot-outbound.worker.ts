import { retryPlan, sendProviderMessage } from '@cajeerbots/message-core';
import { SerialPoller } from '@cajeerbots/core';
import { PrismaService, workspacePrefix, workspaceTarget, workspaceMarker, workspaceKeyAllowed, workspaceText } from '@cajeerbots/db';
import { decryptSecret, assertBotTokenRef } from '@cajeerbots/security';

export interface BotOutboundWorkerOptions {
  pollIntervalMs?: number;
  batchSize?: number;
  maxAttempts?: number;
}

export class BotOutboundWorker {
  private poller?: SerialPoller;
  private running = false;

  constructor(
    private readonly prisma = new PrismaService(),
    private readonly options: BotOutboundWorkerOptions = {},
  ) {}

  async start(): Promise<void> {
    await this.prisma.connect();
    this.poller = new SerialPoller(this.options.pollIntervalMs ?? 5000, () => this.tick(), (error) => console.error('[worker] bot-outbound.worker tick failed:', error instanceof Error ? error.name : 'unknown'));
    await this.poller.start();
    console.log('[worker] bot outbound worker 1.0.12 started');
  }

  async stop(): Promise<void> {
    await this.poller?.stop();
    await this.prisma.close();
  }

  async tick(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      const rows = await this.prisma.botOutboundMessage.findMany({
        where: { OR: [{ id: { startsWith: workspacePrefix }, status: { in: ['pending', 'sending'] } }, { NOT: { id: { startsWith: workspacePrefix } }, status: { in: ['pending', 'failed', 'sending'] } }], availableAt: { lte: new Date() } },
        orderBy: { createdAt: 'asc' },
        take: this.options.batchSize ?? 25,
        include: { account: true },
      });
      for (const row of rows) await this.deliver(row.id);
    } finally {
      this.running = false;
    }
  }

  private async deliver(id: string): Promise<void> {
    if (id.startsWith(workspacePrefix)) { await this.deliverWorkspace(id); return; }
    const maxAttempts = this.options.maxAttempts ?? 8;
    // A provider may have accepted the request just before the process died.
    // VK's stable random_id is replay-safe; Telegram has no idempotency key.
    const previous = await this.prisma.botOutboundMessage.findUnique({ where: { id }, select: { provider: true, status: true } });
    if (!previous) return;
    if (previous.status === 'sending' && previous.provider !== 'vk') {
      await this.prisma.botOutboundMessage.updateMany({
        where: { id, status: 'sending', availableAt: { lte: new Date() } },
        data: { status: 'dead', lastError: 'PROVIDER_OUTCOME_UNKNOWN_AFTER_CRASH' },
      });
      return;
    }
    const claim = await this.prisma.botOutboundMessage.updateMany({ where: { id, status: { in: ['pending', 'failed', 'sending'] }, availableAt: { lte: new Date() } }, data: { status: 'sending', attempts: { increment: 1 }, availableAt: new Date(Date.now() + 300_000) } });
    if (!claim.count) return;
    const row = await this.prisma.botOutboundMessage.findUniqueOrThrow({ where: { id }, include: { account: true } });
    const where = { id, status: 'sending' as const, attempts: row.attempts };
    if (row.provider === 'discord' || row.account.communityId !== row.communityId || row.account.provider !== row.provider) {
      await this.prisma.botOutboundMessage.updateMany({ where, data: { status: 'dead', lastError: 'Invalid account binding or interaction-only response' } });
      return;
    }
    try {
      if (!row.account.isActive || row.account.communityId !== row.communityId || row.account.provider !== row.provider || row.attempts > maxAttempts) throw new Error('Inactive, mismatched, exhausted or interaction-only account');
      const token = await this.resolveToken(row.account.tokenRef, row.account.provider, row.account.communityId);
      const providerMessageId = await sendProviderMessage({ provider: row.provider, token, targetId: row.targetId, text: row.text, buttons: row.buttons, id: row.id });
      await this.prisma.botOutboundMessage.updateMany({
        where,
        data: { status: 'sent', providerMessageId, sentAt: new Date(), lastError: null },
      });
    } catch (error) {
      const plan = retryPlan(row.provider, error, row.attempts, maxAttempts);
      await this.prisma.botOutboundMessage.updateMany({
        where,
        data: { status: plan.status, lastError: plan.reason, availableAt: plan.availableAt },
      });
    }
  }


  private async deliverWorkspace(id: string): Promise<void> {
    // The provider outcome of an interrupted workspace delivery is unknown.
    // Do not silently leave a leased 'sending' row forever or resend it.
    await this.prisma.botOutboundMessage.updateMany({
      where: { id, status: 'sending', availableAt: { lte: new Date() } },
      data: { status: 'dead', lastError: 'workspace_uncertain_after_crash' },
    });
    const claim = await this.prisma.botOutboundMessage.updateMany({ where: { id, status: 'pending', availableAt: { lte: new Date() } }, data: { status: 'sending', attempts: { increment: 1 }, availableAt: new Date(Date.now() + 300_000) } });
    if (!claim.count) return;
    const row = await this.prisma.botOutboundMessage.findUniqueOrThrow({ where: { id }, include: { account: true } });
    const where = { id, status: 'sending' as const, attempts: row.attempts };
    let token: string;
    try {
      const key = row.targetType.split(':')[1] ?? '';
      const target = workspaceTarget(key, row.communityId);
      const apiKey = await this.prisma.apiKey.findFirst({ where: { id: key, revokedAt: null, OR: [{ expiresAt: null }, { expiresAt: { gt: new Date() } }] } });
      if (!apiKey || !workspaceKeyAllowed(apiKey.scopes, row.communityId) || !target || target.accountId !== row.accountId || target.channelId !== row.targetId || target.provider !== row.provider || row.account.communityId !== row.communityId || row.account.provider !== row.provider || !row.account.isActive || row.targetType !== workspaceMarker(key, row.account.updatedAt.toISOString()) || !workspaceText(row.text) || row.attempts > 8) throw new Error('Workspace preflight failed');
      token = await this.resolveToken(row.account.tokenRef, row.account.provider, row.account.communityId);
    } catch {
      await this.prisma.botOutboundMessage.updateMany({ where, data: { status: 'dead', lastError: 'workspace_preflight' } });
      return;
    }
    // Once a provider request starts, an error or process crash is ambiguous. Never auto-retry.
    try {
      const providerMessageId = await sendProviderMessage({ provider: row.provider, token, targetId: row.targetId, text: row.text, id });
      if (!providerMessageId) throw new Error('Missing receipt');
      await this.prisma.botOutboundMessage.updateMany({ where, data: { status: 'sent', providerMessageId, sentAt: new Date(), lastError: null } });
    } catch {
      await this.prisma.botOutboundMessage.updateMany({ where, data: { status: 'dead', lastError: 'workspace_uncertain' } });
    }
  }

  private async resolveToken(tokenRef: string | null | undefined, provider: string, communityId: string): Promise<string> {
    if (!tokenRef) throw new Error('Bot account tokenRef пустой');
    assertBotTokenRef(provider, tokenRef, communityId);
    if (tokenRef.startsWith('env:')) {
      const value = process.env[tokenRef.slice(4)];
      if (!value) throw new Error(`Env token не найден: ${tokenRef}`);
      return value;
    }
    if (tokenRef.startsWith('secret:')) {
      const key = tokenRef.slice(7);
      const secret = await this.prisma.secret.findUnique({ where: { key } });
      if (!secret) throw new Error(`Secret не найден: ${key}`);
      const encryptionKey = process.env.SECRETS_ENCRYPTION_KEY ?? (process.env.NODE_ENV === 'production' ? undefined : process.env.JWT_SECRET);
      if (!encryptionKey) throw new Error('SECRETS_ENCRYPTION_KEY required for bot token decryption');
      const payload = { algorithm: secret.algorithm as 'aes-256-gcm', ciphertext: secret.ciphertext, iv: secret.iv, authTag: secret.authTag };
      try { return decryptSecret(payload, encryptionKey); }
      catch (error) {
        const legacy = process.env.LEGACY_SECRETS_ENCRYPTION_KEY;
        if (!legacy) throw error;
        return decryptSecret(payload, legacy);
      }
    }
    throw new Error('Invalid bot token reference');
  }
}

