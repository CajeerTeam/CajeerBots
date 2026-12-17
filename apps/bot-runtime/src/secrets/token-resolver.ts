import { decryptSecret, assertBotTokenRef } from '@cajeerbots/security';
import type { PrismaService } from '@cajeerbots/db';

export async function resolveTokenRef(prisma: PrismaService, tokenRef: string | null | undefined, provider: string, communityId: string): Promise<string | undefined> {
  if (!tokenRef) return undefined;
  assertBotTokenRef(provider, tokenRef, communityId);
  if (tokenRef.startsWith('env:')) return process.env[tokenRef.slice('env:'.length)];
  if (tokenRef.startsWith('secret:')) {
    const key = tokenRef.slice('secret:'.length);
    const secret = await prisma.secret.findUnique({ where: { key } });
    if (!secret) throw new Error(`Secret не найден для tokenRef=${tokenRef}`);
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
