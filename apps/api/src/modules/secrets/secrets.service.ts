import { Injectable, NotFoundException, BadRequestException, ConflictException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import { decryptSecret, encryptSecret, type EncryptedSecretPayload, type Principal } from '@cajeerbots/security';

interface SecretInput { key: string; value: string; description?: string; reason?: string }
const secretMetadata = (key: string, reason?: string) => ({ key, ...(reason ? { reason } : {}) });

@Injectable()
export class SecretsService {
  constructor(private readonly prisma: PrismaService) {}

  // Server-side integration only. Never expose this resolver from a controller or Console proxy.
  async resolveIntegrationSecret(key: string): Promise<string | null> {
    const secret = await this.prisma.secret.findUnique({
      where: { key }, select: { algorithm: true, ciphertext: true, iv: true, authTag: true },
    });
    if (!secret) return null;
    return this.decrypt({ algorithm: secret.algorithm as 'aes-256-gcm', ciphertext: secret.ciphertext, iv: secret.iv, authTag: secret.authTag });
  }

  async list() {
    const secrets = await this.prisma.secret.findMany({
      orderBy: { key: 'asc' }, select: { id: true, key: true, description: true, version: true, createdAt: true, updatedAt: true, rotatedAt: true },
    });
    return secrets.map((secret) => ({ ...secret, ref: `secret:${secret.key}` }));
  }

  async get(key: string) {
    const secret = await this.prisma.secret.findUnique({
      where: { key }, select: { id: true, key: true, description: true, version: true, createdAt: true, updatedAt: true, rotatedAt: true },
    });
    if (!secret) throw new NotFoundException('Secret не найден');
    return { ...secret, ref: `secret:${secret.key}` };
  }

  async reveal(key: string, actor: Principal) {
    const secret = await this.prisma.secret.findUnique({ where: { key } });
    if (!secret) throw new NotFoundException('Secret не найден');
    // Never log even the prefix/suffix of a credential. Fail closed if audit fails.
    const value = this.decrypt({ algorithm: secret.algorithm as 'aes-256-gcm', ciphertext: secret.ciphertext, iv: secret.iv, authTag: secret.authTag });
    await this.audit(actor, 'secret.reveal', secret.id, { key });
    return { key, value, masked: '••••', version: secret.version };
  }

  // POST creates exactly once: a duplicate key must never rotate a credential.
  // The unique constraint is enforced by PostgreSQL, including concurrent callers.
  async create(input: SecretInput, actor: Principal) {
    const encrypted = this.encrypt(input.value);
    try {
      return await this.prisma.$transaction(async (tx) => {
        const created = await tx.secret.create({ data: { key: input.key, description: input.description, ...encrypted } });
        await tx.auditLog.create({ data: auditData(actor, 'secret.create', created.id, secretMetadata(input.key, input.reason)) });
        return secretView(created);
      });
    } catch (error) {
      if (typeof error === 'object' && error !== null && 'code' in error && (error as {code?:string}).code === 'P2002') {
        throw new ConflictException('Секрет уже существует — используйте ротацию');
      }
      throw error;
    }
  }

  async upsert(input: SecretInput, actor: Principal, allowCreate = true) {
    const encrypted = this.encrypt(input.value);
    // SERIALIZABLE guarantees each previous version is archived exactly once.
    for (let attempt = 0; attempt < 4; attempt++) {
      try {
        return await this.prisma.$transaction(async (tx) => {
          const existing = await tx.secret.findUnique({ where: { key: input.key } });
          if (!existing) {
            if (!allowCreate) throw new NotFoundException('Secret не найден');
            const created = await tx.secret.create({ data: { key: input.key, description: input.description, ...encrypted } });
            await tx.auditLog.create({ data: auditData(actor, 'secret.create', created.id, secretMetadata(input.key, input.reason)) });
            return secretView(created);
          }
          await tx.secretHistory.create({ data: {
            secretId: existing.id, version: existing.version, algorithm: existing.algorithm,
            ciphertext: existing.ciphertext, iv: existing.iv, authTag: existing.authTag,
            actorId: actor.id, reason: input.reason,
          } });
          const updated = await tx.secret.update({
            where: { id: existing.id },
            data: { description: input.description ?? existing.description, ...encrypted, version: { increment: 1 }, rotatedAt: new Date() },
          });
          await tx.auditLog.create({ data: auditData(actor, 'secret.update', existing.id, secretMetadata(input.key, input.reason)) });
          return secretView(updated);
        }, { isolationLevel: 'Serializable' });
      } catch (error) {
        if (!isRetryable(error) || attempt === 3) throw error;
      }
    }
    throw new Error('Unreachable secret transaction state');
  }

  rotate(key: string, input: Omit<SecretInput, 'key'>, actor: Principal) { return this.upsert({ key, ...input }, actor, false); }

  async remove(key: string, actor: Principal) {
    return this.prisma.$transaction(async (tx) => {
      const existing = await tx.secret.findUnique({ where: { key }, select: { id: true, key: true } });
      if (!existing) throw new NotFoundException('Secret не найден');
      await tx.auditLog.create({ data: auditData(actor, 'secret.delete', existing.id, { key }) });
      await tx.secret.delete({ where: { key } });
      return { deleted: true, key };
    });
  }

  async history(key: string) {
    const secret = await this.prisma.secret.findUnique({ where: { key }, include: { history: { orderBy: { createdAt: 'desc' } } } });
    if (!secret) throw new NotFoundException('Secret не найден');
    return secret.history.map((entry) => ({ id: entry.id, version: entry.version, actorId: entry.actorId, reason: entry.reason, createdAt: entry.createdAt }));
  }

  private encrypt(value: string) { return encryptSecretForStorage(value); }
  private decrypt(payload: EncryptedSecretPayload) {
    try { return decryptSecret(payload, secretEncryptionKey()); }
    catch (error) {
      const legacy = process.env.LEGACY_SECRETS_ENCRYPTION_KEY;
      if (!legacy) throw error;
      return decryptSecret(payload, legacy);
    }
  }
  private audit(actor: Principal, action: string, resourceId: string, metadata: Record<string, unknown>) {
    return this.prisma.auditLog.create({ data: auditData(actor, action, resourceId, metadata) });
  }
}

function secretView(secret: { id: string; key: string; description: string | null; version: number; createdAt: Date; updatedAt: Date; rotatedAt: Date | null }) {
  return { id: secret.id, key: secret.key, description: secret.description, version: secret.version,
    createdAt: secret.createdAt, updatedAt: secret.updatedAt, rotatedAt: secret.rotatedAt, ref: `secret:${secret.key}` };
}

function auditData(actor: Principal, action: string, resourceId: string, metadata: Record<string, unknown>) {
  return { actorId: actor.id, actorType: actor.type, action, resource: 'secret', resourceId, metadata: metadata as never };
}

function secretEncryptionKey(): string {
  const key = process.env.SECRETS_ENCRYPTION_KEY;
  if (key) return key;
  if (process.env.NODE_ENV === 'production') throw new BadRequestException('SECRETS_ENCRYPTION_KEY обязателен для production (JWT_SECRET нельзя использовать для шифрования)');
  const fallback = process.env.JWT_SECRET;
  if (!fallback) throw new BadRequestException('SECRETS_ENCRYPTION_KEY не задан');
  return fallback;
}

function isRetryable(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && ['P2034', 'P2002'].includes((error as { code?: string }).code ?? '');
}

// Use the same production encryption policy for bot credentials and operator-managed secrets.
export function encryptSecretForStorage(value: string) { return encryptSecret(value, secretEncryptionKey()); }
