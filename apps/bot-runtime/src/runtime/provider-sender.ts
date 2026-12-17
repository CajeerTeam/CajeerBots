import { retryPlan, sendProviderMessage } from '@cajeerbots/message-core';
import type { PrismaService } from '@cajeerbots/db';
import { resolveTokenRef } from '../secrets/token-resolver.js';
import type { RuntimeBotAccount } from './load-bot-accounts.js';

export async function sendProviderText(
  prisma: PrismaService,
  account: RuntimeBotAccount,
  message: { outboundMessageId?: string; targetId?: string; text: string; buttons?: unknown },
): Promise<void> {
  if (!message.targetId) return;
  if (!account.id.startsWith('env:') && !await prisma.botAccount.findFirst({
    where: { id: account.id, communityId: account.communityId, provider: account.provider, isActive: true, tokenRef: account.tokenRef },
  })) return;
  const id = message.outboundMessageId;
  if (id?.startsWith('workspace-')) throw new Error('Workspace delivery requires dedicated worker');
  if (!id) {
    await sendProviderMessage({ provider: account.provider, token: account.token, targetId: message.targetId, text: message.text, buttons: message.buttons });
    return;
  }
  const claim = await prisma.botOutboundMessage.updateMany({
    where: { id, accountId: account.id, communityId: account.communityId, status: { in: ['pending', 'failed'] }, availableAt: { lte: new Date() } },
    data: { status: 'sending', attempts: { increment: 1 }, availableAt: new Date(Date.now() + 300_000) },
  });
  if (!claim.count) return;
  const row = await prisma.botOutboundMessage.findUniqueOrThrow({ where: { id } });
  const where = { id, status: 'sending' as const, attempts: row.attempts };
  try {
    if (row.attempts > 8) throw new Error('Attempts exhausted');
    const providerMessageId = await sendProviderMessage({ provider: account.provider, token: account.token, targetId: row.targetId, text: row.text, buttons: row.buttons, id });
    await prisma.botOutboundMessage.updateMany({ where, data: { status: 'sent', providerMessageId, sentAt: new Date(), lastError: null } });
  } catch (error) {
    const plan = retryPlan(account.provider, error, row.attempts);
    await prisma.botOutboundMessage.updateMany({ where, data: { status: plan.status, lastError: plan.reason, availableAt: plan.availableAt } });
  }
}

export async function retryOutboundMessage(prisma: PrismaService, messageId: string): Promise<{ sent: boolean; id: string }> {
  if (messageId.startsWith('workspace-')) throw new Error('Workspace delivery requires dedicated worker');
  const message = await prisma.botOutboundMessage.findUnique({ where: { id: messageId }, include: { account: true } });
  if (!message) throw new Error(`Bot outbound message не найден: ${messageId}`);
  if (message.provider === 'discord' || !message.account.isActive || message.communityId !== message.account.communityId || message.provider !== message.account.provider) {
    throw new Error('Inactive or mismatched account');
  }
  const token = await resolveTokenRef(prisma, message.account.tokenRef, message.account.provider, message.account.communityId);
  if (!token) throw new Error('Bot token unavailable');
  const account: RuntimeBotAccount = {
    id: message.account.id,
    communityId: message.account.communityId,
    provider: message.account.provider,
    mode: message.account.mode,
    username: message.account.username,
    tokenRef: message.account.tokenRef,
    token,
  };
  await sendProviderText(prisma, account, { outboundMessageId: messageId, targetId: message.targetId, text: message.text, buttons: message.buttons });
  const updated = await prisma.botOutboundMessage.findUniqueOrThrow({ where: { id: messageId } });
  return { sent: updated.status === 'sent', id: messageId };
}
