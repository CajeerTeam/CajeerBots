// The stable release requires actual, version-bound rehearsal and security evidence.
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { spawnSync } from 'node:child_process';
export const stableVersion = '1.1.1';
export const isStableVersion = value => typeof value === 'string' && /^(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)$/.test(value);
export const stablePrefix = `cajeerbots-${stableVersion}`;
export const stableSuffixes = ['.zip', '.image.tar.gz', '.sbom.cdx.json', '.audit.json', '.rehearsal.json', '.container-audit.json'];
export const requiredPhases = ['clean-install-stable','pilot-capacity-enforcement','clean-install-rc6','rc6-community-backup-and-sentinels','worker-unavailable','http-load-durable-backlog','worker-restart','queue-drain','upgrade-rc6-to-stable','verify-upgraded-data','stable-community-backup-restore','stable-stop-worker','create-discord-fixture','reload-bot-runtime','signed-discord-form-e2e','stable-http-load','stable-restart-worker','stable-queue-drain','restore-original-into-fresh-project','start-restored-rc6','verify-restored-data','stable-instance-backup-restore'];
const imageId = value => typeof value === 'string' && /^sha256:[a-f0-9]{64}$/.test(value);
const check = (condition, message) => { if (!condition) throw Error(message); };
export function validateStableEvidence({ report, audit, sbom, containerAudit, commit }, version = stableVersion) {
  check(isStableVersion(version), 'Invalid stable version');
  const phaseBase = version === '1.1.1' ? [requiredPhases[0], 'console-clean-install-acceptance', 'console-managed-ga-readiness', ...requiredPhases.slice(1)]
    : version === '1.0.14' ? [requiredPhases[0], 'console-clean-install-acceptance', ...requiredPhases.slice(1)] : requiredPhases;
  const capacityIndex = version === '1.1.1' ? 4 : version === '1.0.14' ? 3 : 2;
  const basic = ['1.0.7','1.0.8','1.0.9','1.0.10','1.0.11','1.0.12','1.0.13','1.0.14','1.1.1'].includes(version) ? [...phaseBase.slice(0,capacityIndex),'production-ga-capacity-cutover', ...phaseBase.slice(capacityIndex)] : phaseBase;
  const phases = version === '1.0.0' ? basic : [...basic,'stable-patch-upgrade-restore', ...(['1.0.2','1.0.3','1.0.4','1.0.5','1.0.6','1.0.7','1.0.8','1.0.9','1.0.10','1.0.11','1.0.12','1.0.13','1.0.14','1.1.1'].includes(version) ? ['previous-patch-upgrade-restore'] : [])];
  check(/^[a-f0-9]{40}$/.test(commit), 'Invalid commit');
  check(report?.format === 'cajeerbots.rehearsal.v1' && report.passed === true && report.commit === commit && report.baselineVersion === '1.0.0-rc.6' && report.targetVersion === version, 'Wrong or failed rehearsal');
  check(imageId(report.targetImageId) && imageId(report.baselineImageId) && report.targetImageId !== report.baselineImageId, 'Missing immutable rehearsal image IDs');
  check(Number.isInteger(report.count) && report.count >= 1000 && report.count <= 10000 && Number.isInteger(report.concurrency) && report.concurrency >= 8 && report.concurrency <= 64, 'Insufficient rehearsal workload');
  check(Array.isArray(report.phases) && report.phases.length === phases.length && phases.every((name,i) => report.phases[i]?.name === name && report.phases[i].passed === true && Number.isFinite(report.phases[i].durationMs)), 'Missing, failed or unordered rehearsal phase');
  check(report.phases.find(p=>p.name==='pilot-capacity-enforcement').result?.passed===true, 'Pilot capacity probe failed');
  if (['1.0.7','1.0.8','1.0.9','1.0.10','1.0.11','1.0.12','1.0.13','1.0.14','1.1.1'].includes(version)) {
    const ga = report.phases.find(p=>p.name==='production-ga-capacity-cutover').result;
    check(ga?.passed===true && ga.capacityReleased===true && ga.communitiesCreated>5 && ga.botsCreated>10, 'GA PostgreSQL capacity cutover not verified');
  }
  if (['1.0.14','1.1.1'].includes(version)) {
    const accepted = result => result?.passed === true && result.communityCreated === true &&
      result.auditVerified === true && result.csrfVerified === true && result.sessionRevoked === true;
    check(accepted(report.phases.find(p=>p.name==='console-clean-install-acceptance')?.result), 'Real Console clean-install acceptance missing');
    check(accepted(report.phases.find(p=>p.name==='previous-patch-upgrade-restore')?.result?.consoleAcceptance), 'Real Console upgrade acceptance missing');
  }
  if (version === '1.1.1') {
    const readiness = report.phases.find(p => p.name === 'console-managed-ga-readiness')?.result;
    check(readiness?.passed === true && readiness.healthy === true && readiness.version === version && readiness.imageId === report.targetImageId,
      'Production Console service/image readiness missing');
  }
  for (const name of ['http-load-durable-backlog','stable-http-load']) {
    const load = report.phases.find(p => p.name === name).result?.load;
    check(load?.passed === true && load.failed === 0 && Array.isArray(load.errors) && load.errors.length === 0 && load.succeeded === report.count && load.rps >= 10 && load.p95Ms <= 1500, `Load gate failed: ${name}`);
  }
  for (const name of ['queue-drain','stable-queue-drain']) {
    const result = report.phases.find(p=>p.name===name).result;
    check(result?.count===report.count && Number.isFinite(result.drainMs) && result.drainMs>=0 && result.drainMs<=180000, `Queue drain gate failed: ${name}`);
  }
  const baseline=report.phases.find(p=>p.name==='queue-drain').result;
  for (const name of ['verify-upgraded-data','verify-restored-data']) {
    const result=report.phases.find(p=>p.name===name).result;
    check(typeof baseline.id==='string' && baseline.id.length>0 && result?.id===baseline.id && result.count===report.count && result.communityId===baseline.communityId, `Data verification mismatch: ${name}`);
  }
  const stable = report.phases.find(p=>p.name==='stable-queue-drain').result;
  const stableRestore = report.phases.find(p=>p.name==='stable-instance-backup-restore').result;
  check(typeof stable.id==='string' && stable.id.length>0 && stableRestore?.id===stable.id && stableRestore.count===report.count && stableRestore.communityId===stable.communityId, 'Stable instance restore data mismatch');
  if (version !== '1.0.0') {
    const patch = report.phases.find(p=>p.name==='stable-patch-upgrade-restore').result;
    check(patch?.baselineVersion==='1.0.0' && patch.baselineImageId==='sha256:442e91aa9fe026983fce4e024f0152300c828bc0e22cfbf30599efe0dcd91618' && patch.targetVersion===version && patch.count===report.count && patch.upgraded===true && patch.restored===true && typeof patch.id==='string' && patch.id.length>0 && patch.load?.passed===true && patch.load.failed===0 && Array.isArray(patch.load.errors) && patch.load.errors.length===0 && patch.load.succeeded===report.count && patch.load.rps>=10 && patch.load.p95Ms<=1500 && Number.isFinite(patch.drainMs) && patch.drainMs>=0 && patch.drainMs<=180000, 'Stable patch upgrade/restore evidence missing or failed');
  }
  if (['1.0.2','1.0.3','1.0.4','1.0.5','1.0.6','1.0.7','1.0.8','1.0.9','1.0.10','1.0.11','1.0.12','1.0.13','1.0.14','1.1.1'].includes(version)) {
    const previous = report.phases.find(p=>p.name==='previous-patch-upgrade-restore').result;
    const validWork = work => typeof work?.id==='string' && work.id.length>0 && typeof work.communityId==='string' && work.communityId.length>0 && work.count===report.count && work.load?.passed===true && work.load.failed===0 && Array.isArray(work.load.errors) && work.load.errors.length===0 && work.load.succeeded===report.count && Number.isFinite(work.load.rps) && work.load.rps>=10 && Number.isFinite(work.load.p95Ms) && work.load.p95Ms>=0 && work.load.p95Ms<=1500 && Number.isFinite(work.drainMs) && work.drainMs>=0 && work.drainMs<=180000;
    const expectedBaselineVersion = version === '1.1.1' ? '1.1.0' : version === '1.1.0' ? '1.0.14' : version === '1.0.14' ? '1.0.13' : version === '1.0.13' ? '1.0.12' : version === '1.0.12' ? '1.0.11' : version === '1.0.11' ? '1.0.10' : version === '1.0.10' ? '1.0.9' : version === '1.0.9' ? '1.0.8' : version === '1.0.8' ? '1.0.7' : version === '1.0.7' ? '1.0.6' : version === '1.0.6' ? '1.0.5' : version === '1.0.5' ? '1.0.4' : version === '1.0.4' ? '1.0.3' : version === '1.0.3' ? '1.0.2' : '1.0.1';
    const expectedBaselineCommit = ['1.0.4','1.0.5','1.0.6','1.0.7','1.0.8','1.0.9','1.0.10','1.0.11','1.0.12','1.0.13','1.0.14','1.1.1'].includes(version) ? report.previousSourceCommit : version === '1.0.3' ? 'e2cc8d9ed9cb0b75cb1de181aff06b5797c88f46' : 'b535b328bb633b1a495697fa3c15e171375b31ea';
    check((!['1.0.4','1.0.5','1.0.6','1.0.7','1.0.8','1.0.9','1.0.10','1.0.11','1.0.12','1.0.13','1.0.14','1.1.1'].includes(version) || (/^[a-f0-9]{40}$/.test(expectedBaselineCommit) && expectedBaselineCommit !== commit)) && previous?.baselineVersion===expectedBaselineVersion && previous.baselineCommit===expectedBaselineCommit && imageId(previous.baselineImageId) && previous.baselineImageId!==report.targetImageId && previous.targetVersion===version && previous.upgraded===true && previous.restored===true && previous.maintenanceJobsMigrated===true && validWork(previous) && validWork(previous.postUpgrade) && previous.postUpgrade.id!==previous.id && previous.postUpgrade.communityId!==previous.communityId, 'Previous patch acceptance evidence missing or failed');
  }
  const vulnerabilities = audit?.metadata?.vulnerabilities;
  check(vulnerabilities && Number.isInteger(vulnerabilities.high) && Number.isInteger(vulnerabilities.critical) && vulnerabilities.high === 0 && vulnerabilities.critical === 0 && !audit.error, 'npm audit missing or high/critical findings');
  check(sbom?.bomFormat === 'CycloneDX' && sbom.specVersion === '1.5' && sbom.metadata?.component?.version === version && sbom.components?.some(c => c.name === 'nodejs') && sbom.components?.some(c => c.purl?.startsWith('pkg:deb/')), 'Incomplete stable SBOM');
  check(containerAudit?.ArtifactType === 'container_image' && containerAudit.Metadata?.ImageID === report.targetImageId && Array.isArray(containerAudit.Results) && containerAudit.Results.some(r => r.Class === 'os-pkgs'), 'Missing container scan of tested image');
  check(containerAudit.Results.every(r => (r.Vulnerabilities ?? []).every(v => !['HIGH','CRITICAL'].includes(v.Severity))), 'Container audit has high/critical findings');
  return report.targetImageId;
}
export async function readStableEvidence(dir, commit, version = stableVersion) {
  const json = async suffix => JSON.parse(await readFile(join(dir,`cajeerbots-${version}`+suffix),'utf8'));
  return validateStableEvidence({ report: await json('.rehearsal.json'), audit: await json('.audit.json'), sbom: await json('.sbom.cdx.json'), containerAudit: await json('.container-audit.json'), commit }, version);
}
export function requireStableManifest(manifest, version = stableVersion) {
  check(isStableVersion(version) && manifest.version === version && manifest.channel === 'stable', 'Stable channel/version required');
  check(manifest.files.length === stableSuffixes.length && stableSuffixes.every(s => manifest.files.some(f => f.path === `cajeerbots-${version}`+s)), 'Incomplete stable artifact set');
}
// Docker save config filename is content-addressed. Verify the archive before it is signed or loaded.
export function verifyImageArchive(path, expectedId, expectedCommit, version = stableVersion) {
  check(imageId(expectedId), 'Invalid image ID');
  const tar = (args, maxBuffer=16*1024*1024) => {
    const result = spawnSync('tar', args, {encoding:null,maxBuffer,timeout:120000});
    check(!result.error && result.status === 0, 'Cannot read runtime archive'); return result.stdout;
  };
  const manifest = JSON.parse(tar(['-xOzf',path,'manifest.json']).toString('utf8'));
  check(Array.isArray(manifest) && manifest.length === 1, 'Expected exactly one saved image');
  check(Array.isArray(manifest[0].RepoTags) && manifest[0].RepoTags.length === 1 && manifest[0].RepoTags[0] === `cajeerbots:${version}`, 'Unexpected runtime image tag');
  const config = manifest[0].Config;
  check(typeof config === 'string' && /^(?:blobs\/sha256\/)?[a-f0-9]{64}(?:\.json)?$/.test(config), 'Invalid image config path');
  const bytes = tar(['-xOzf',path,config]);
  check('sha256:'+createHash('sha256').update(bytes).digest('hex') === expectedId, 'Archive image differs from rehearsed image');
  const metadata = JSON.parse(bytes.toString('utf8'));
  check(metadata.config?.Labels?.['org.opencontainers.image.revision'] === expectedCommit, 'Runtime image source commit mismatch');
  return expectedId;
}
