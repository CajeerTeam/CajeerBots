import { createHash } from 'node:crypto';
import { PrismaService } from '@cajeerbots/db';
import { SerialPoller } from '@cajeerbots/core';
import { TelegramAdapter } from '../adapters/telegram.adapter.js';
import { VkAdapter } from '../adapters/vk.adapter.js';
import { DiscordAdapter } from '../adapters/discord.adapter.js';
import { InteractionRouter } from '@cajeerbots/interaction-core';
import { loadRuntimeBotAccounts, type RuntimeBotAccount } from './load-bot-accounts.js';
import { configureRouterFromDatabase } from './runtime-interactions.js';
import { startRuntimeStatus, type RuntimeStatusHandle } from './runtime-records.js';
import { BotWebhookServer } from './webhook-server.js';
import type { BotAdapter } from '../adapters/bot-adapter.js';

export interface BotRuntimeOptions { mode: 'polling' | 'webhook'; }

type ManagedAccount = {
  account: RuntimeBotAccount;
  fingerprint: string;
  handle: RuntimeStatusHandle;
  adapter?: BotAdapter;
  unhealthySince?: number;
  failures: number;
  nextAttemptAt: number;
};

function fingerprint(account: RuntimeBotAccount): string {
  // Detect both changed token references AND rotation of the secret behind the same ref.
  return createHash('sha256').update(JSON.stringify([account.id, account.communityId, account.provider, account.mode, account.tokenRef, account.token])).digest('hex');
}

function makeAdapter(router: InteractionRouter, prisma: PrismaService, account: RuntimeBotAccount): BotAdapter {
  const adapterOptions = { mode: account.mode, account, prisma };
  if (account.provider === 'telegram') return new TelegramAdapter(router, adapterOptions);
  if (account.provider === 'vk') return new VkAdapter(router, adapterOptions);
  return new DiscordAdapter(router, adapterOptions);
}

export async function createRuntime(options: BotRuntimeOptions): Promise<{ start(): Promise<void>; stop(): Promise<void> }> {
  const prisma = new PrismaService();
  await prisma.connect();
  try {
    const router = new InteractionRouter();
    await configureRouterFromDatabase(prisma, router);
    const entries = new Map<string, ManagedAccount>();
    let ready = false;
    let stopped = false;
    const server = new BotWebhookServer(prisma, router, [], () => ready && !stopped, options.mode);

    const forget = async (id: string, reason?: Error) => {
      const entry = entries.get(id);
      if (!entry) return;
      entries.delete(id);
      if (entry.adapter) {
        try { await entry.adapter.stop(); } catch { console.warn(`[bot-runtime] account=${id} stop failed`); }
      }
      await entry.handle.stop(reason);
    };

    const reconcile = async () => {
      if (stopped) return;
      // A changed account, disabled bot, secret rotation, or new webhook route is
      // reconciled without restarting unrelated bots or dropping their updates.
      const accounts = await loadRuntimeBotAccounts(prisma, options.mode);
      if (stopped) return;
      server.setAccounts(accounts.filter((account) => account.mode === 'webhook'));
      const current = new Map(accounts.map((account) => [account.id, account]));
      for (const [id, entry] of entries) {
        const account = current.get(id);
        if (!account || fingerprint(account) !== entry.fingerprint) await forget(id, new Error('Account configuration changed'));
      }
      for (const account of accounts) {
        if (stopped) return;
        let entry = entries.get(account.id);
        if (!entry) {
          entry = { account, fingerprint: fingerprint(account), handle: await startRuntimeStatus(prisma, account), failures: 0, nextAttemptAt: 0 };
          entries.set(account.id, entry);
        }
        if (account.mode === 'polling') {
          const healthy = entry.adapter?.isHealthy?.() === true;
          const now = Date.now();
          if (healthy) {
            entry.unhealthySince = undefined;
            entry.failures = 0;
          } else {
            entry.unhealthySince ??= now;
            // Discord gateway and VK transport have built-in reconnect. Give them
            // a grace period before tearing down the client and rebuilding it.
            const grace = entry.adapter ? 45_000 : 0;
            if (now >= entry.nextAttemptAt && now - entry.unhealthySince >= grace) {
              if (entry.adapter) {
                try { await entry.adapter.stop(); } catch { console.warn(`[bot-runtime] account=${account.id} reconnect stop failed`); }
              }
              entry.adapter = undefined;
              try {
                const adapter = makeAdapter(router, prisma, account);
                if (!adapter.isConfigured()) throw new Error('Bot credentials unavailable');
                // Keep a reference before starting, so an interrupted startup can stop it.
                entry.adapter = adapter;
                await adapter.start();
                entry.unhealthySince = undefined;
                entry.failures = 0;
                entry.nextAttemptAt = 0;
              } catch (error) {
                entry.failures += 1;
                entry.nextAttemptAt = now + Math.min(300_000, 1000 * (2 ** Math.min(8, entry.failures)));
                entry.unhealthySince = now;
                console.error(`[bot-runtime] account=${account.id} provider=${account.provider} reconnect failed:`, error instanceof Error ? error.name : 'unknown');
              }
            }
          }
        }
        await entry.handle.beat(account.mode === 'webhook' ? true : entry.adapter?.isHealthy?.() === true);
      }
    };

    const heartbeat = new SerialPoller(Number(process.env.BOT_RUNTIME_HEARTBEAT_MS ?? 15_000), reconcile,
      (error) => console.error('[bot-runtime] reconcile failed:', error instanceof Error ? error.name : 'unknown'));
    let started = false;
    const stop = async () => {
      if (stopped) return;
      stopped = true;
      ready = false;
      await heartbeat.stop();
      await server.stop();
      for (const id of [...entries.keys()]) await forget(id);
      await prisma.close();
    };
    return {
      async start() {
        if (started || stopped) return;
        started = true;
        try {
          await server.start();
          await heartbeat.start();
          if (!stopped) ready = true;
        } catch (error) { await stop(); throw error; }
      },
      stop,
    };
  } catch (error) { await prisma.close(); throw error; }
}
