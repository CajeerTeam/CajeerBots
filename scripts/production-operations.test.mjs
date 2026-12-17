import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync, chmodSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { rotateBackups, backupCandidates } from './backup-rotate.mjs';
import { validateTarget, runOperationsLoad } from './production-ops-load.mjs';
import { sampleIsFresh, thresholdSustained, evaluateAlertRules } from '../packages/observability/src/alerts.ts';

const now = new Date('2026-12-18T12:00:00.000Z');
function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), 'cajeer-ops-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const env = join(dir, 'production.env');
  writeFileSync(env, 'NODE_ENV=production\n', { mode: 0o600 });
  const backups = join(dir, 'backups');
  mkdirSync(backups, { mode: 0o700 });
  return { dir, env, backups };
}
function dummyManifest() { return { project: 'demo', version: '1.0.11', files: { 'database.dump': { bytes: 42, sha256: 'abc' } } }; }

test('backup rotation validates new snapshot, always restarts writers and retains newest two', async t => {
  const { env, backups } = fixture(t);
  for (const day of ['20261215','20261216']) mkdirSync(join(backups, `backup-${day}T120000Z-abcdefabcdef`), { mode: 0o700 });
  const calls = [];
  const result = await rotateBackups({ project: 'demo', envFile: env, image: 'cajeerbots:1.0.11', destinationRoot: backups, keep: 2, now }, {
    run: async args => { calls.push(args[0]); if (args[0] === 'backup') mkdirSync(args[4], { mode: 0o700 }); },
    verify: async () => dummyManifest(),
  });
  assert.deepEqual(calls, ['backup', 'start']);
  assert.equal(result.verified, true); assert.equal(result.restarted, true);
  assert.equal(result.deleted, 1);
  assert.equal(backupCandidates(backups).length, 2);
});
test('failed backup still attempts restart and never prunes retained snapshots', async t => {
  const { env, backups } = fixture(t);
  const old = join(backups, 'backup-20261215T120000Z-abcdefabcdef'); mkdirSync(old);
  const calls = [];
  await assert.rejects(rotateBackups({ project: 'demo', envFile: env, image: 'cajeerbots:1.0.11', destinationRoot: backups, now }, {
    run: async args => { calls.push(args[0]); if (args[0] === 'backup') throw Error('pg_dump failed'); },
    verify: async () => dummyManifest(),
  }), /pg_dump failed/);
  assert.deepEqual(calls, ['backup', 'start']);
  assert.equal(backupCandidates(backups).length, 1);
});
test('restart failure blocks pruning and is surfaced to the operator', async t => {
  const { env, backups } = fixture(t);
  await assert.rejects(rotateBackups({ project: 'demo', envFile: env, image: 'cajeerbots:1.0.11', destinationRoot: backups, now }, {
    run: async args => { if (args[0] === 'backup') mkdirSync(args[4]); else throw Error('service failed readiness'); },
    verify: async () => dummyManifest(),
  }), /service failed readiness/);
  assert.equal(backupCandidates(backups).length, 1);
});
test('unsafe backup root permissions and symlink root are rejected', async t => {
  const { env, backups } = fixture(t);
  chmodSync(backups, 0o755);
  await assert.rejects(rotateBackups({ project: 'demo', envFile: env, image: 'cajeerbots:1.0.11', destinationRoot: backups }), /private/);
  chmodSync(backups, 0o700);
  const link = join(backups, '..', 'linked-backups');
  symlinkSync(backups, link);
  await assert.rejects(rotateBackups({ project: 'demo', envFile: env, image: 'cajeerbots:1.0.11', destinationRoot: link }), /symlink|private/);
});
test('load probe accepts only loopback health URLs, validates non-200 and measures real HTTP calls', async () => {
  assert.throws(() => validateTarget('http://evil.example/api/health'), /loopback/);
  assert.throws(() => validateTarget('http://127.0.0.1:3000/api/health?token=secret'), /plain/);
  let hits = 0;
  const good = await runOperationsLoad({ url: 'http://127.0.0.1:3000/api/health', count: 10, concurrency: 2, minRps: 0, maxP95Ms: 1000, fetcher: async () => { hits++; return { ok: true, json: async () => ({ status: 'ok' }) }; } });
  assert.equal(hits, 10); assert.equal(good.failed, 0); assert.equal(good.passed, true);
  const bad = await runOperationsLoad({ url: 'http://localhost:3000/api/health', count: 3, concurrency: 1, minRps: 0, maxP95Ms: 1000, fetcher: async () => ({ ok: false, status: 503 }) });
  assert.equal(bad.passed, false); assert.equal(bad.failed, 3);
});
test('freshness and sustained alert windows detect gaps and temporary spikes', () => {
  assert.equal(sampleIsFresh(new Date(now.getTime() - 150_000), now), false);
  assert.equal(sampleIsFresh(new Date(now.getTime() - 30_000), now), true);
  const since = new Date(now.getTime() - 60_000);
  const prev = { value: 10, collectedAt: new Date(since.getTime() - 10_000) };
  const samples = [{ value: 10, collectedAt: new Date(since.getTime() + 10_000) }, { value: 10, collectedAt: now }];
  assert.equal(thresholdSustained(samples, prev, 'gt', 5, since, 120_000), true);
  assert.equal(thresholdSustained([{ ...samples[0], value: 0 }, samples[1]], prev, 'gt', 5, since, 120_000), false);
  assert.equal(thresholdSustained(samples, { ...prev, collectedAt: new Date(since.getTime() - 300_000) }, 'gt', 5, since, 120_000), false);
});
function alertDb(current, { prior, history, incident = null } = {}) {
  const rule = { id: 'r1', code: 'backlog', title: 'Backlog high', metric: 'outbox.pending', operator: 'gt', threshold: 10, durationSeconds: 60, cooldownSeconds: 60, severity: 'critical' };
  const calls = [];
  const db = {
    observabilityAlertRule: { findMany: async () => [rule], update: async () => ({}) },
    observabilityMetricSample: {
      findFirst: async q => q.where.collectedAt ? (prior ?? null) : current,
      findMany: async () => history ?? [],
    },
    observabilityIncident: { findUnique: async () => incident, upsert: async () => ({ id: 'i1' }), update: async () => ({ id: 'i1' }) },
    observabilityAlertEvent: { create: async ({ data }) => { calls.push(data.status); return data; } },
    $transaction: async fn => fn(db),
  };
  return { db, calls };
}
test('active threshold without full sustained history does not fire', async () => {
  const f = alertDb({ id: 's1', value: 20, source: 'database', collectedAt: now });
  const r = await evaluateAlertRules(f.db, now);
  assert.equal(r.fired, 0); assert.deepEqual(f.calls, []);
});
test('complete sustained history fires exactly once; an open incident is not re-fired', async () => {
  const cutoff = new Date(now.getTime() - 60_000);
  const previous = { value: 20, collectedAt: new Date(cutoff.getTime() - 1000) };
  const history = [{ value: 20, collectedAt: new Date(now.getTime() - 30_000) }, { value: 20, collectedAt: now }];
  const current = { id: 's1', value: 20, source: 'database', collectedAt: now };
  const f = alertDb(current, { prior: previous, history });
  assert.equal((await evaluateAlertRules(f.db, now)).fired, 1);
  assert.deepEqual(f.calls, ['fired']);
  const opened = alertDb(current, { prior: previous, history, incident: { id: 'i1', status: 'open' } });
  assert.equal((await evaluateAlertRules(opened.db, now)).fired, 0);
});
test('stale samples do not resolve open incidents; fresh recovery does', async () => {
  const stale = alertDb({ id: 's', source: 'database', value: 0, collectedAt: new Date(now.getTime() - 600_000) }, { incident: { id: 'i', status: 'open' } });
  assert.equal((await evaluateAlertRules(stale.db, now)).resolved, 0);
  const recent = alertDb({ id: 's', source: 'database', value: 0, collectedAt: now }, { incident: { id: 'i', status: 'open' } });
  assert.equal((await evaluateAlertRules(recent.db, now)).resolved, 1);
  assert.deepEqual(recent.calls, ['resolved']);
});
