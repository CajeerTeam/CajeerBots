import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { ConflictException, ForbiddenException, NotFoundException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import type { Principal } from '@cajeerbots/security';
import { CommunitiesService } from './communities.service.js';

// Real PostgreSQL acceptance: create/update, unique constraint, audit persistence
// and community-grant filtering. Run in isolated CI database after migrations.
describe('1.0.10 Community Management: PostgreSQL acceptance', () => {
  const prisma = new PrismaService();
  const service = new CommunitiesService(prisma);
  const actor: Principal = { id: 'community-management-e2e', type: 'system', scopes: ['*'] };
  const suffix = randomUUID().replaceAll('-', '');
  const slugA = `community-a-${suffix}`;
  const slugB = `community-b-${suffix}`;
  const ids: string[] = [];
  beforeAll(async () => { await prisma.$connect(); });
  afterAll(async () => {
    await prisma.auditLog.deleteMany({ where: { resource: 'community', resourceId: { in: ids } } });
    await prisma.community.deleteMany({ where: { id: { in: ids } } });
    await prisma.$disconnect();
  });
  it('creates both real communities with audit logs and persisted fields', async () => {
    const first = await service.create({ slug: slugA, title: 'First Community', language: 'ru' }, actor);
    ids.push(first.id);
    const second = await service.create({ slug: slugB, title: 'Second Community', language: 'en' }, actor);
    ids.push(second.id);
    const stored = await service.get(first.id);
    expect(stored.slug).toBe(slugA);
    expect(stored.language).toBe('ru');
    const audits = await prisma.auditLog.findMany({ where: { action: 'community.create', resourceId: { in: ids } } });
    expect(audits).toHaveLength(2);
    expect(audits.map(x => x.metadata)).toEqual(expect.arrayContaining([
      expect.objectContaining({ slug: slugA }), expect.objectContaining({ slug: slugB }),
    ]));
  });
  it('persists edited fields and audit, rolls back a duplicate slug', async () => {
    const updated = await service.update(ids[0], { title: 'Edited Community', language: 'en' }, actor);
    expect(updated.title).toBe('Edited Community');
    expect((await prisma.community.findUniqueOrThrow({ where: { id: ids[0] } })).language).toBe('en');
    await expect(service.update(ids[0], { slug: slugB, title: 'Must rollback' }, actor)).rejects.toBeInstanceOf(ConflictException);
    expect((await service.get(ids[0])).title).toBe('Edited Community');
    expect(await prisma.auditLog.count({ where: { action: 'community.update', resourceId: ids[0] } })).toBe(1);
    await expect(service.update('missing-community-id', { title: 'None' }, actor)).rejects.toBeInstanceOf(NotFoundException);
  });
  it('allows only one insert under concurrent duplicate creation', async () => {
    const contested = `community-concurrent-${suffix}`;
    const results = await Promise.allSettled(Array.from({ length: 3 }, () => service.create({ slug: contested, title: 'Concurrent', language: 'ru' }, actor)));
    const ok = results.filter((r): r is PromiseFulfilledResult<Awaited<ReturnType<typeof service.create>>> => r.status === 'fulfilled');
    const failed = results.filter((r): r is PromiseRejectedResult => r.status === 'rejected');
    expect(ok).toHaveLength(1);
    expect(failed).toHaveLength(2);
    expect(failed.every(r => r.reason instanceof ConflictException)).toBe(true);
    ids.push(ok[0].value.id);
    expect(await prisma.auditLog.count({ where: { action: 'community.create', resourceId: ok[0].value.id } })).toBe(1);
  });
  it('lists only granted community IDs for tenant-scoped accounts', async () => {
    const scoped: Principal = { id: 'operator', type: 'user', scopes: [`community:${ids[0]}`, 'communities:read', 'communities:write'] };
    const visible = await service.list(scoped);
    expect(visible.map(c => c.id)).toEqual([ids[0]]);
    expect(() => service.list({ ...scoped, scopes: ['communities:read'] })).toThrow(ForbiddenException);
  });
});
