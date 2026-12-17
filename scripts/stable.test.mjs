import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile, rm, mkdir, copyFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createHash, generateKeyPairSync } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { validateStableEvidence, verifyImageArchive, requireStableManifest, stableSuffixes, stablePrefix } from './stable-evidence.mjs';
import { evaluatePilot, pilotLimits, capacitySql } from './pilot-policy.mjs';
const commit='a'.repeat(40);
const phases=['clean-install-stable','console-clean-install-acceptance','console-managed-ga-readiness','pilot-capacity-enforcement','production-ga-capacity-cutover','clean-install-rc6','rc6-community-backup-and-sentinels','worker-unavailable','http-load-durable-backlog','worker-restart','queue-drain','upgrade-rc6-to-stable','verify-upgraded-data','stable-community-backup-restore','stable-stop-worker','create-discord-fixture','reload-bot-runtime','signed-discord-form-e2e','stable-http-load','stable-restart-worker','stable-queue-drain','restore-original-into-fresh-project','start-restored-rc6','verify-restored-data','stable-instance-backup-restore','stable-patch-upgrade-restore','previous-patch-upgrade-restore'];
const id='sha256:'+'b'.repeat(64);
function evidence(){ const e = {commit,report:{format:'cajeerbots.rehearsal.v1',passed:true,commit,previousSourceCommit:'d'.repeat(40),baselineVersion:'1.0.0-rc.6',targetVersion:'1.1.0',targetImageId:id,baselineImageId:'sha256:'+'c'.repeat(64),count:1000,concurrency:16,phases:phases.map(name=>({name,passed:true,durationMs:100,result:{passed:true,count:1000,drainMs:500,id:"fixture",communityId:"fixture-community",baselineVersion:'1.0.0',baselineImageId:'sha256:442e91aa9fe026983fce4e024f0152300c828bc0e22cfbf30599efe0dcd91618',targetVersion:'1.1.0',upgraded:true,restored:true,load:{passed:true,failed:0,succeeded:1000,errors:[],rps:100,p95Ms:20}}}))},audit:{metadata:{vulnerabilities:{high:0,critical:0}}},sbom:{bomFormat:'CycloneDX',specVersion:'1.5',metadata:{component:{version:'1.1.0'}},components:[{name:'nodejs'},{purl:'pkg:deb/debian/libc6@1'}]},containerAudit:{ArtifactType:'container_image',Metadata:{ImageID:id},Results:[{Class:'os-pkgs',Vulnerabilities:[]}]}}; Object.assign(e.report.phases.find(p=>p.name==='console-clean-install-acceptance').result,{passed:true,communityCreated:true,auditVerified:true,csrfVerified:true,sessionRevoked:true}); Object.assign(e.report.phases.find(p=>p.name==='console-managed-ga-readiness').result,{passed:true,healthy:true,version:'1.1.0',imageId:id}); Object.assign(e.report.phases.find(p=>p.name==='production-ga-capacity-cutover').result,{capacityReleased:true,communitiesCreated:6,botsCreated:11}); const last=e.report.phases.at(-1).result; Object.assign(last,{baselineVersion:'1.0.14',baselineCommit:'d'.repeat(40),baselineImageId:'sha256:'+'e'.repeat(64),maintenanceJobsMigrated:true,consoleAcceptance:{passed:true,communityCreated:true,auditVerified:true,csrfVerified:true,sessionRevoked:true},postUpgrade:{...last,id:'fresh',communityId:'fresh-community'}}); return e; }
test('stable evidence requires all real rehearsal phases, load, immutable image and clean audits',()=>{assert.equal(validateStableEvidence(evidence()),id); for(const mutate of [e=>e.report.phases.pop(),e=>e.report.phases[1].passed=false,e=>e.report.phases.find(p=>p.name==='http-load-durable-backlog').result.load.failed=1,e=>e.report.phases.find(p=>p.name==='stable-http-load').result.load.rps=1,e=>e.report.count=10,e=>e.report.commit='d'.repeat(40),e=>e.audit.metadata.vulnerabilities.high=1,e=>e.containerAudit.Metadata.ImageID='sha256:'+'d'.repeat(64),e=>e.containerAudit.Results[0].Vulnerabilities.push({Severity:'CRITICAL'}),e=>e.sbom.components=[]]){const e=evidence();mutate(e);assert.throws(()=>validateStableEvidence(e));}});
test('stable manifest cannot be RC or omit evidence',()=>{const manifest={version:'1.1.0',channel:'stable',files:stableSuffixes.map(s=>({path:stablePrefix+s}))};requireStableManifest(manifest);assert.throws(()=>requireStableManifest({...manifest,channel:'rc'}));assert.throws(()=>requireStableManifest({...manifest,files:manifest.files.slice(1)}));});
test('actual tar.gz image config is bound to tested image and source commit',async t=>{const dir=await mkdtemp(join(tmpdir(),'stable-image-'));t.after(()=>rm(dir,{recursive:true,force:true}));const config=Buffer.from(JSON.stringify({config:{Labels:{'org.opencontainers.image.revision':commit}}}));const hash=createHash('sha256').update(config).digest('hex');await writeFile(join(dir,hash+'.json'),config);await writeFile(join(dir,'manifest.json'),JSON.stringify([{Config:hash+'.json',RepoTags:['cajeerbots:1.1.0'],Layers:[]}]));const path=join(dir,'image.tar.gz');const result=spawnSync('tar',['-czf',path,'-C',dir,'manifest.json',hash+'.json']);assert.equal(result.status,0);assert.equal(verifyImageArchive(path,'sha256:'+hash,commit),'sha256:'+hash);assert.throws(()=>verifyImageArchive(path,id,commit),/differs/);assert.throws(()=>verifyImageArchive(path,'sha256:'+hash,'d'.repeat(40)),/commit mismatch/);});
test('pilot capacity bounds reject injection, fractional and excessive values',()=>{assert.deepEqual(pilotLimits('2','3'),{maxCommunities:2,maxBotAccounts:3});assert.match(capacitySql('2','3'),/LOCK TABLE communities, bot_accounts/);for(const input of ['0','6','1.5','1;DROP TABLE communities','1e0','01','Infinity'])assert.throws(()=>pilotLimits(input,'1'));assert.throws(()=>pilotLimits('1','11'));});
const snapshot={version:'1.1.0',health:{api:true,runtime:true,worker:true},capacity:{maxCommunities:2,maxBotAccounts:3,communities:1,botAccounts:2},communities:1,botAccounts:2,activeBots:2,healthyBots:2,backlog:1,oldestDueMs:100,dead:0};
test('pilot health gates fail on stale bots, queue age, dead letters or counter drift',()=>{assert(evaluatePilot(snapshot).passed);for(const patch of [{version:'1.0.0-rc.6'},{health:{api:true,runtime:true,worker:false}},{capacity:null},{communities:2},{healthyBots:1},{dead:1},{backlog:1001},{oldestDueMs:300001}])assert.equal(evaluatePilot({...snapshot,...patch}).passed,false);});
test('real stable packager rejects source-only release, even with override disabled',async t=>{const dir=await mkdtemp(join(tmpdir(),'stable-package-'));t.after(()=>rm(dir,{recursive:true,force:true}));await mkdir(join(dir,'scripts'));for(const file of ['release-dist.mjs','release-artifacts.mjs','stable-evidence.mjs'])await copyFile(new URL(file,import.meta.url),join(dir,'scripts',file));for(const [name,content] of Object.entries({'VERSION':'1.1.0','package.json':'{"version":"1.1.0"}','pnpm-lock.yaml':'fixture-only','.env.production.example':'X=example','docker-compose.prod.yml':'services: {}'}))await writeFile(join(dir,name),content);for(const args of [['init','-q'],['add','.'],['-c','user.name=Test','-c','user.email=test@example.org','commit','-qm','fixture']])assert.equal(spawnSync('git',args,{cwd:dir}).status,0);const key=join(dir,'key.pem');await writeFile(key,generateKeyPairSync('ed25519').privateKey.export({type:'pkcs8',format:'pem'}));const result=spawnSync(process.execPath,['scripts/release-dist.mjs'],{cwd:dir,env:{...process.env,RELEASE_SIGNING_KEY_FILE:key,RELEASE_REQUIRE_EVIDENCE:'0'},encoding:'utf8'});assert.notEqual(result.status,0);assert.match(result.stderr,/Stable requires all six/);});

test('patch gate rejects absent or false upgrade evidence, and validates historical 1.0.0 without bypassing its gates',()=>{
  const e=evidence(); assert.equal(validateStableEvidence(e),id);
  const patch=e.report.phases.at(-2); patch.result.restored=false;
  assert.throws(()=>validateStableEvidence(e),/patch upgrade/);
  e.report.phases.pop();assert.throws(()=>validateStableEvidence(e),/Missing, failed or unordered/);
  e.report.phases.pop();
  e.report.phases=e.report.phases.filter(p=>!['production-ga-capacity-cutover','console-clean-install-acceptance','console-managed-ga-readiness'].includes(p.name));
  e.report.targetVersion='1.0.0';e.sbom.metadata.component.version='1.0.0';
  assert.equal(validateStableEvidence(e,'1.0.0'),id);
  e.audit.metadata.vulnerabilities.high=1;
  assert.throws(()=>validateStableEvidence(e,'1.0.0'),/audit/);
});

test('pilot rejects negative counts, future/invalid ages and impossible bot totals',()=>{
  for(const patch of [{backlog:-1},{dead:-1},{oldestDueMs:-1},{oldestDueMs:Infinity},{activeBots:-1,healthyBots:-1},{activeBots:3,healthyBots:3},{healthyBots:2.5},{health:{api:true,runtime:true,worker:1}}]) assert.equal(evaluatePilot({...snapshot,...patch}).passed,false);
  assert.equal(evaluatePilot(null).passed,false);
});

test('pilot waits for transient readiness, but never waives hard failures or an exhausted gate',async()=>{
  const {waitForPilot}=await import('./pilot-policy.mjs');
  let calls=0, waits=0;
  const options={attempts:3,pause:async()=>{waits++;}};
  assert.equal((await waitForPilot(()=>({...snapshot,healthyBots:++calls===3?2:0,passed:true}),options)).passed,true);
  assert.equal(calls,3); assert.equal(waits,2);
  calls=0; waits=0;
  assert.equal((await waitForPilot(()=>{calls++;return {...snapshot,dead:1,passed:true};},options)).passed,false);
  assert.equal(calls,1); assert.equal(waits,0);
  assert.equal((await waitForPilot(()=>({...snapshot,healthyBots:0}),options)).passed,false);
  await assert.rejects(waitForPilot(()=>snapshot,{attempts:0}),/Invalid/);
});

test('runtime heartbeat follows connection readiness and refuses stale account configuration',async t=>{
  // CI uses the real built module. A dependency-free local check can transpile the
  // type-only imports using the same TypeScript compiler as the existing source tests.
  let startRuntimeStatus;
  if(process.env.TS_COMPILER_PATH){
    const {pathToFileURL}=await import('node:url');
    const {readFile}=await import('node:fs/promises');
    const ts=(await import(pathToFileURL(process.env.TS_COMPILER_PATH).href)).default;
    const dir=await mkdtemp(join(tmpdir(),'pilot-runtime-'));t.after(()=>rm(dir,{recursive:true,force:true}));
    const source=await readFile(new URL('../apps/bot-runtime/src/runtime/runtime-records.ts',import.meta.url),'utf8');
    const path=join(dir,'runtime-records.mjs');await writeFile(path,ts.transpileModule(source,{compilerOptions:{target:ts.ScriptTarget.ES2022,module:ts.ModuleKind.ESNext}}).outputText);
    ({startRuntimeStatus}=await import(pathToFileURL(path).href));
  }else ({startRuntimeStatus}=await import('../apps/bot-runtime/dist/runtime/runtime-records.js'));
  const account={id:'bot1',communityId:'c1',provider:'telegram',mode:'polling',tokenRef:'env:TELEGRAM_BOT_TOKEN',token:'not-logged'};
  let current={...account,isActive:true}, row;
  const prisma={botRuntimeStatus:{
    create:async({data})=>(row={id:'status1',...data}),
    updateMany:async({where,data})=>{
      if(!row||where.id!==row.id)return {count:0};
      if(where.account&&!Object.entries(where.account.is).every(([key,value])=>current?.[key]===value))return {count:0};
      Object.assign(row,data);return {count:1};
    }
  }};
  const handle=await startRuntimeStatus(prisma,account);
  await handle.beat(false);assert.equal(row.status,'failed');assert.equal(row.error,'Provider connection not ready');
  await handle.beat(true);assert.equal(row.status,'running');assert.equal(row.stoppedAt,null);
  current={...current,tokenRef:'env:TELEGRAM_BOT_TOKEN_SECOND'};
  await handle.beat();assert.equal(row.status,'stopped');assert(row.stoppedAt instanceof Date);
  assert(!JSON.stringify(row).includes(account.token));
  row=undefined;await handle.beat();await handle.stop();
});

test('1.1.0 requires exact previous source, independent image, recovery and new writes',()=>{
  for(const mutate of [p=>p.baselineCommit='f'.repeat(40),p=>p.baselineImageId=id,p=>p.restored=false,p=>p.maintenanceJobsMigrated=false,p=>p.postUpgrade.load.failed=1,p=>p.postUpgrade.id=p.id,p=>p.postUpgrade.load.p95Ms=-1]) {const e=evidence();mutate(e.report.phases.at(-1).result);assert.throws(()=>validateStableEvidence(e),/Previous patch acceptance/);}
  const old=evidence();old.report.phases=old.report.phases.filter(p=>!['production-ga-capacity-cutover','console-clean-install-acceptance','console-managed-ga-readiness'].includes(p.name));old.report.targetVersion='1.0.2';old.sbom.metadata.component.version='1.0.2';old.report.phases.at(-2).result.targetVersion='1.0.2';old.report.phases.at(-1).result.targetVersion='1.0.2';old.report.phases.at(-1).result.baselineVersion='1.0.1';old.report.phases.at(-1).result.baselineCommit='b535b328bb633b1a495697fa3c15e171375b31ea';assert.equal(validateStableEvidence(old,'1.0.2'),id);
});

test('1.1.0 release refuses unhealthy, absent, or mismatched managed Console runtime',()=>{
  for(const change of [
    e=>{e.report.phases.find(p=>p.name==='console-managed-ga-readiness').result.healthy=false},
    e=>{e.report.phases.find(p=>p.name==='console-managed-ga-readiness').result.imageId='sha256:'+'f'.repeat(64)},
    e=>{e.report.phases.find(p=>p.name==='console-managed-ga-readiness').result.version='1.0.14'},
    e=>{e.report.phases=e.report.phases.filter(p=>p.name!=='console-managed-ga-readiness')},
  ]) {const e=evidence();change(e);assert.throws(()=>validateStableEvidence(e),/Console service\/image readiness|Missing, failed or unordered/);}
});
test('1.1.0 rejects bypassed Console clean-install and upgrade acceptance even with green workloads',()=>{ for(const change of [e=>{e.report.phases.find(p=>p.name==='console-clean-install-acceptance').result.csrfVerified=false}, e=>{e.report.phases.at(-1).result.consoleAcceptance.sessionRevoked=false}, e=>{delete e.report.phases.at(-1).result.consoleAcceptance}]){const e=evidence();change(e);assert.throws(()=>validateStableEvidence(e),/Console .* acceptance missing/)} });
