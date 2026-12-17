#!/usr/bin/env node
import assert from 'node:assert/strict';
import { randomBytes, randomUUID, generateKeyPairSync } from 'node:crypto';
import { mkdtempSync, readFileSync, writeFileSync, rmSync, mkdirSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const [baselineImage, targetImage, reportArg, countArg = '100', concurrencyArg = '8', patchBaselineImage, previousImage] = process.argv.slice(2);
assert(baselineImage && targetImage && reportArg, 'Usage: production-rehearsal.mjs BASELINE_IMAGE TARGET_IMAGE REPORT [COUNT] [CONCURRENCY] PATCH_BASELINE_IMAGE PREVIOUS_114_IMAGE');
assert.notEqual(baselineImage, targetImage);
assert.equal(process.env.CAJEER_REHEARSAL_ISOLATED, '1', 'Explicit disposable instance confirmation required');
const count = Number(countArg), concurrency = Number(concurrencyArg);
assert(Number.isInteger(count) && count >= 1 && count <= 10000 && Number.isInteger(concurrency) && concurrency >= 1 && concurrency <= 64);
const reportPath = resolve(reportArg); mkdirSync(dirname(reportPath), { recursive: true });
const dir = mkdtempSync(join(tmpdir(), 'cajeer-rehearsal-'));
const source = `cajeer-stable-${randomUUID().slice(0, 8)}`, restored = `${source}-restore`, clean = `${source}-clean`, stableRestored = `${source}-stable-restore`, patch = `${source}-patch`, patchRestored = `${source}-patch-restore`, previous = `${source}-previous`, previousRestored = `${source}-previous-restore`;
const envFile = join(dir, 'env.production'), backup = join(dir, 'backup');
const password = randomBytes(32).toString('base64url');
const { privateKey, publicKey } = generateKeyPairSync('ed25519');
const publicHex = publicKey.export({ type: 'spki', format: 'der' }).subarray(-32).toString('hex');
const fixtureConfig = `\nBOT_WEBHOOK_CREDENTIALS={"rehearsal-discord":{"publicKey":"${publicHex}"}}\nCAJEER_REHEARSAL_PRIVATE_KEY=${privateKey.export({ type: 'pkcs8', format: 'der' }).toString('base64')}\nDISCORD_BOT_TOKEN_REHEARSAL=fixture-no-provider-network\n`; 
writeFileSync(envFile, readFileSync(join(root, '.env.production.example'), 'utf8')
  .replace('BOT_WEBHOOK_CREDENTIALS={}', '')
  .replaceAll('replace-with-generated-password', password).replaceAll('replace-with-generated-secret', () => randomBytes(48).toString('base64url')) + '\nCAJEER_REHEARSAL_ISOLATED=1\nCAJEER_API_HOST_PORT=0\nCAJEER_BOT_HOST_PORT=0\nAPI_RATE_LIMIT_MAX=50000\nEVENT_API_WORKER_INTERVAL_MS=250\nEVENT_API_WORKER_BATCH_SIZE=100\n' + fixtureConfig, { mode: 0o600 });
const report = { format: 'cajeerbots.rehearsal.v1', startedAt: new Date().toISOString(), baselineImage, targetImage, baselineVersion: '1.0.0-rc.6', targetVersion: '1.1.0', count, concurrency, phases: [], passed: false };
const save = () => writeFileSync(reportPath, JSON.stringify(report, null, 2) + '\n', { mode: 0o600 });
function run(cmd, args, options = {}) {
  const result = spawnSync(cmd, args, { cwd: root, env: options.env ?? process.env, timeout: 30 * 60 * 1000, encoding: 'utf8', maxBuffer: 16 * 1024 * 1024, stdio: ['ignore', options.capture ? 'pipe' : 'inherit', 'inherit'] });
  if (result.error || result.status !== 0) throw new Error(`${cmd} ${args.slice(0, 2).join(' ')} failed (${result.error?.message ?? result.status ?? result.signal})`);
  return result.stdout?.trim();
}
function compose(project, image, args, capture = false) {
  return run('docker', ['compose', '--project-name', project, '--env-file', envFile, '-f', 'docker-compose.prod.yml', ...args], { capture, env: { ...process.env, CAJEER_ENV_FILE: envFile, CAJEER_IMAGE: image, COMPOSE_PROFILES: '' } });
}
function ops(...args) { return run(process.execPath, ['scripts/instance-ops.mjs', ...args]); }
function phase(name, fn) {
  const start = Date.now();
  try { const result = fn(); if (result?.load?.passed === false) { report.phases.push({ name, passed: false, durationMs: Date.now() - start, result }); save(); throw Error('HTTP load gate failed'); } report.phases.push({ name, passed: true, durationMs: Date.now() - start, ...(result === undefined ? {} : { result }) }); save(); return result; }
  catch (e) { if (report.phases.at(-1)?.name !== name) report.phases.push({ name, passed: false, durationMs: Date.now() - start, error: e.message }); save(); throw e; }
}
function installWorkload(project, image) {
  for (const file of ['rehearsal-workload.mjs', 'rehearsal-load.mjs']) compose(project, image, ['cp', `scripts/${file}`, `api:/app/scripts/${file}`]);
}
function workload(project, image, action, state, ...args) {
  const encoded = state ? Buffer.from(JSON.stringify(state)).toString('base64url') : '';
  return JSON.parse(compose(project, image, ['exec', '-T', 'api', 'node', 'scripts/rehearsal-workload.mjs', action, encoded, ...args.map(String)], true));
}
let state;
try {
  report.commit = run('git', ['rev-parse', 'HEAD'], { capture: true });
  report.baselineImageId = run('docker', ['image', 'inspect', '--format', '{{.Id}}', baselineImage], { capture: true });
  report.targetImageId = run('docker', ['image', 'inspect', '--format', '{{.Id}}', targetImage], { capture: true });
  assert.equal(run('docker',['image','inspect','--format','{{index .Config.Labels "org.opencontainers.image.revision"}}',targetImage],{capture:true}), report.commit, 'Target image must be built from current commit');
  phase('clean-install-stable', () => {
    compose(clean, targetImage, ['up', '-d', '--no-build', '--wait', '--wait-timeout', '240']);
    assert.equal(compose(clean, targetImage, ['exec', '-T', 'api', 'node', 'apps/cli/dist/main.js', '--version'], true), '1.1.0');
  });
  // Exercise the real Console server against the running API and PostgreSQL,
  // including admin bootstrap, signed-in operations, CSRF, audit and session revoke.
  phase('console-clean-install-acceptance', () => {
    compose(clean, targetImage, ['--profile','console','up','-d','--no-build','--wait','--wait-timeout','240']);
    const result = JSON.parse(compose(clean,targetImage,['exec','-T','api','node','scripts/console-live-acceptance.mjs'],true));
    assert.equal(result.passed,true);
    assert.equal(result.auditVerified,true);
    assert.equal(result.sessionRevoked,true);
    return result;
  });
  phase('console-managed-ga-readiness', () => {
    const container = compose(clean, targetImage, ['ps', '-q', 'console'], true);
    assert(/^[a-f0-9]{12,64}$/.test(container), 'Managed Console container not found');
    const consoleImageId = run('docker', ['inspect', '--format', '{{.Image}}', container], {capture:true});
    assert.equal(consoleImageId, report.targetImageId, 'Console not running tested production image');
    const version = compose(clean, targetImage, ['exec', '-T', 'console', 'node', '-p', "require('node:fs').readFileSync('VERSION','utf8').trim()"], true);
    assert.equal(version, '1.1.0');
    const result = JSON.parse(compose(clean, targetImage, ['exec', '-T', 'console', 'node', '-e',
      "fetch('http://127.0.0.1:4173/console/health',{signal:AbortSignal.timeout(5000)}).then(async r=>{console.log(JSON.stringify({healthy:r.ok && (await r.json()).status==='ok'}))}).catch(()=>process.exit(1))"], true));
    assert.equal(result.healthy, true, 'Production Console readiness probe failed');
    return {passed:true, healthy:true, version, imageId: consoleImageId};
  });
  phase('pilot-capacity-enforcement', () => {
    compose(clean,targetImage,['exec','-T','api','node','scripts/pilot-capacity-e2e.mjs']);
    const status=JSON.parse(compose(clean,targetImage,['exec','-T','api','node','scripts/pilot-probe.mjs'],true));
    assert.equal(status.passed,true);
    return status;
  });
  phase('production-ga-capacity-cutover', () => {
    const result = JSON.parse(compose(clean,targetImage,['exec','-T','api','node','scripts/ga-capacity-e2e.mjs'],true));
    assert.equal(result.passed,true);
    assert.equal(result.capacityReleased,true);
    assert(result.communitiesCreated > 5 && result.botsCreated > 10);
    compose(clean,targetImage,['down','-v','--remove-orphans']);
    return result;
  });
  phase('clean-install-rc6', () => {
    compose(source, baselineImage, ['up', '-d', '--no-build', '--wait', '--wait-timeout', '240']);
    assert.equal(compose(source, baselineImage, ['exec', '-T', 'api', 'node', 'apps/cli/dist/main.js', '--version'], true), '1.0.0-rc.6');
    installWorkload(source, baselineImage);
  });
  state = phase('rc6-community-backup-and-sentinels', () => workload(source, baselineImage, 'prepare'));
  phase('worker-unavailable', () => compose(source, baselineImage, ['stop', '-t', '40', 'worker']));
  // Test backlog persistence during a worker outage.
  state = phase('http-load-durable-backlog', () => workload(source, baselineImage, 'publish', state, count, concurrency, process.env.REHEARSAL_P95_MS ?? 1500, process.env.REHEARSAL_MIN_RPS ?? 0));
  // Restart worker and drain so instance backup has a consistent delivered-state baseline.
  phase('worker-restart', () => compose(source, baselineImage, ['start', 'worker']));
  state = phase('queue-drain', () => workload(source, baselineImage, 'drain', state, process.env.REHEARSAL_DRAIN_MS ?? 180000));
  phase('upgrade-rc6-to-stable', () => ops('upgrade', source, envFile, baselineImage, backup, targetImage, '1.1.0'));
  phase('verify-upgraded-data', () => { installWorkload(source, targetImage); return workload(source, targetImage, 'verify', state); });
  // New RC6 work exercises duplicate IDs under load after migrating the old data.
  let after = phase('stable-community-backup-restore', () => workload(source, targetImage, 'prepare'));
  phase('stable-stop-worker', () => compose(source, targetImage, ['stop', '-t', '40', 'worker']));
  phase('create-discord-fixture', () => workload(source, targetImage, 'botSetup', after));
  phase('reload-bot-runtime', () => compose(source, targetImage, ['restart', 'bot-runtime']));
  phase('signed-discord-form-e2e', () => workload(source, targetImage, 'botTest', after));
  after = phase('stable-http-load', () => workload(source, targetImage, 'publish', after, count, concurrency, process.env.REHEARSAL_P95_MS ?? 1500, process.env.REHEARSAL_MIN_RPS ?? 0));
  phase('stable-restart-worker', () => compose(source, targetImage, ['start', 'worker']));
  phase('stable-queue-drain', () => workload(source, targetImage, 'drain', after, process.env.REHEARSAL_DRAIN_MS ?? 180000));
  phase('restore-original-into-fresh-project', () => ops('restore', restored, backup));
  phase('start-restored-rc6', () => ops('start', restored, join(backup, 'env.production'), baselineImage, '1.0.0-rc.6'));
  phase('verify-restored-data', () => { installWorkload(restored, baselineImage); return workload(restored, baselineImage, 'verify', state); });
  phase('stable-instance-backup-restore', () => {
    const stableBackup = join(dir, 'stable-backup');
    ops('backup', source, envFile, targetImage, stableBackup);
    ops('restore', stableRestored, stableBackup);
    ops('start', stableRestored, join(stableBackup, 'env.production'), targetImage, '1.1.0');
    return workload(stableRestored, targetImage, 'verify', after);
  });
  phase('stable-patch-upgrade-restore', () => {
    assert(patchBaselineImage, 'Verified 1.0.0 baseline image required');
    const oldId = run('docker',['image','inspect','--format','{{.Id}}',patchBaselineImage],{capture:true});
    assert.equal(oldId,'sha256:442e91aa9fe026983fce4e024f0152300c828bc0e22cfbf30599efe0dcd91618');
    const patchBackup = join(dir,'patch-backup');
    compose(patch,patchBaselineImage,['up','-d','--no-build','--wait','--wait-timeout','240']);
    assert.equal(compose(patch,patchBaselineImage,['exec','-T','api','node','apps/cli/dist/main.js','--version'],true),'1.0.0');
    installWorkload(patch,patchBaselineImage);
    let data=workload(patch,patchBaselineImage,'prepare');
    compose(patch,patchBaselineImage,['stop','-t','40','worker']);
    data=workload(patch,patchBaselineImage,'publish',data,count,concurrency,process.env.REHEARSAL_P95_MS??1500,process.env.REHEARSAL_MIN_RPS??0);
    assert.equal(data.load.passed,true);
    compose(patch,patchBaselineImage,['start','worker']);
    data=workload(patch,patchBaselineImage,'drain',data,process.env.REHEARSAL_DRAIN_MS??180000);
    ops('upgrade',patch,envFile,patchBaselineImage,patchBackup,targetImage,'1.1.0');
    const upgraded=workload(patch,targetImage,'verify',data);
    assert.equal(upgraded.id,data.id);
    ops('restore',patchRestored,patchBackup);
    ops('start',patchRestored,join(patchBackup,'env.production'),patchBaselineImage,'1.0.0');
    const restoredData=workload(patchRestored,patchBaselineImage,'verify',data);
    assert.equal(restoredData.id,data.id);
    return {...data,baselineVersion:'1.0.0',baselineImageId:oldId,targetVersion:'1.1.0',upgraded:true,restored:true};
  });
  phase('previous-patch-upgrade-restore', () => {
    assert(previousImage, 'Exact 1.0.14 source baseline required');
    const baselineCommit = process.env.CAJEER_PREVIOUS_SOURCE_COMMIT;
    report.previousSourceCommit = baselineCommit;
    assert(/^[a-f0-9]{40}$/.test(baselineCommit ?? ''), 'Exact 1.0.14 source SHA must be configured');
    const previousId = run('docker',['image','inspect','--format','{{.Id}}',previousImage],{capture:true});
    assert.notEqual(previousId, report.targetImageId);
    assert.equal(run('docker',['image','inspect','--format','{{index .Config.Labels "org.opencontainers.image.revision"}}',previousImage],{capture:true}),baselineCommit);
    compose(previous,previousImage,['up','-d','--no-build','--wait','--wait-timeout','240']);
    assert.equal(compose(previous,previousImage,['exec','-T','api','node','apps/cli/dist/main.js','--version'],true),'1.0.14');
    installWorkload(previous,previousImage);
    const oldJobs=workload(previous,previousImage,'maintenanceJobs');
    assert(oldJobs.every(j=>j.payload.version==='1.0.14'));
    let data=workload(previous,previousImage,'prepare');
    compose(previous,previousImage,['stop','-t','40','worker']);
    data=workload(previous,previousImage,'publish',data,count,concurrency,process.env.REHEARSAL_P95_MS??1500,process.env.REHEARSAL_MIN_RPS??0);
    assert.equal(data.load.passed,true);
    compose(previous,previousImage,['start','worker']);
    data=workload(previous,previousImage,'drain',data,process.env.REHEARSAL_DRAIN_MS??180000);
    const previousBackup=join(dir,'previous-backup');
    ops('upgrade',previous,envFile,previousImage,previousBackup,targetImage,'1.1.0');
    const newJobs=workload(previous,targetImage,'maintenanceJobs');
    assert.deepEqual(newJobs,oldJobs.map(j=>({...j,payload:{...j.payload,version:'1.1.0'}})));
    const upgraded=workload(previous,targetImage,'verify',data);
    assert.equal(upgraded.id,data.id);
    ops('restore',previousRestored,previousBackup);
    ops('start',previousRestored,join(previousBackup,'env.production'),previousImage,'1.0.14');
    installWorkload(previousRestored,previousImage);
    assert.deepEqual(workload(previousRestored,previousImage,'maintenanceJobs'),oldJobs);
    const recovered=workload(previousRestored,previousImage,'verify',data);
    assert.equal(recovered.id,data.id);
    // Re-run actual writes on the upgraded instance, not merely read old rows.
    let fresh=workload(previous,targetImage,'prepare');
    fresh=workload(previous,targetImage,'publish',fresh,count,concurrency,process.env.REHEARSAL_P95_MS??1500,process.env.REHEARSAL_MIN_RPS??0);
    assert.equal(fresh.load.passed,true);
    fresh=workload(previous,targetImage,'drain',fresh,process.env.REHEARSAL_DRAIN_MS??180000);
    workload(previous,targetImage,'verify',fresh);
    compose(previous,targetImage,['--profile','console','up','-d','--no-build','--wait','--wait-timeout','240']);
    const consoleAcceptance=JSON.parse(compose(previous,targetImage,['exec','-T','api','node','scripts/console-live-acceptance.mjs'],true));
    assert.equal(consoleAcceptance.passed,true);
    return {...data, baselineVersion:'1.0.14',baselineCommit,baselineImageId:previousId,targetVersion:'1.1.0',upgraded:true,restored:true,maintenanceJobsMigrated:true,postUpgrade:fresh,consoleAcceptance};
  });
  report.passed = true;
} catch (error) { console.error(error.message); process.exitCode = 1; }
finally {
  for (const [project, image] of [[source, targetImage], [restored, baselineImage], [clean, targetImage], [stableRestored, targetImage], [patch, targetImage], [patchRestored, patchBaselineImage], [previous,targetImage], [previousRestored,previousImage]].filter(([,image])=>image)) {
    try { compose(project, image, ['down', '-v', '--remove-orphans']); }
    catch (error) { report.passed = false; report.phases.push({ name: `cleanup-${project}`, passed: false, error: error.message }); process.exitCode = 1; }
  }
  rmSync(dir, { recursive: true, force: true });
  report.finishedAt = new Date().toISOString(); save();
  console.log(`Rehearsal report: ${reportPath}`);
}
