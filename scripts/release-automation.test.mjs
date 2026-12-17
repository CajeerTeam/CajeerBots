import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync } from 'node:crypto';
import { copyFile, mkdir, mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawnSync } from 'node:child_process';
import { artifactFingerprint, manifestDigest, signManifest } from './release-artifacts.mjs';
import { requiredPhases, stableVersion, stableSuffixes } from './stable-evidence.mjs';
import { inspectBundle, publishVerifiedRelease } from './publish-verified.mjs';
import { publishRuntimeImage } from './publish-runtime-image.mjs';

const digest = value => createHash('sha256').update(value).digest('hex');
const commit = 'a'.repeat(40), prev = 'd'.repeat(40);
const version = stableVersion;
async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'cajeer-publisher-test-'));
  t.after(() => rm(dir, { recursive:true, force:true }));
  const keys = generateKeyPairSync('ed25519');
  const privatePem = keys.privateKey.export({format:'pem',type:'pkcs8'});
  const publicPem = keys.publicKey.export({format:'pem',type:'spki'});
  const publicKey = join(dir,'trusted-public.pem');
  await writeFile(publicKey,publicPem);
  const bundle = join(dir,'bundle'); await mkdir(bundle);
  const prefix=`cajeerbots-${version}`;
  const config=Buffer.from(JSON.stringify({config:{Labels:{'org.opencontainers.image.revision':commit}}}));
  const imageId=`sha256:${digest(config)}`;
  const dockerFiles=join(dir,'image-files'); await mkdir(dockerFiles);
  await writeFile(join(dockerFiles,`${digest(config)}.json`),config);
  await writeFile(join(dockerFiles,'manifest.json'),JSON.stringify([{Config:`${digest(config)}.json`,RepoTags:[`cajeerbots:${version}`],Layers:[]}]));
  const tar=spawnSync('tar',['-czf',join(bundle,`${prefix}.image.tar.gz`),'-C',dockerFiles,'manifest.json',`${digest(config)}.json`]);
  assert.equal(tar.status,0);
  const report={format:'cajeerbots.rehearsal.v1',passed:true,commit,previousSourceCommit:prev,
    baselineVersion:'1.0.0-rc.6',targetVersion:version,baselineImageId:'sha256:'+'c'.repeat(64),targetImageId:imageId,count:1000,concurrency:16,
    phases:[requiredPhases[0],'console-clean-install-acceptance','console-managed-ga-readiness',requiredPhases[1],'production-ga-capacity-cutover',...requiredPhases.slice(2),'stable-patch-upgrade-restore','previous-patch-upgrade-restore'].map(name=>({name,passed:true,durationMs:120,result:{passed:true,count:1000,drainMs:300,id:'original',communityId:'community',baselineVersion:'1.0.0',baselineImageId:'sha256:442e91aa9fe026983fce4e024f0152300c828bc0e22cfbf30599efe0dcd91618',targetVersion:version,upgraded:true,restored:true,load:{passed:true,failed:0,succeeded:1000,errors:[],rps:100,p95Ms:25}}}))};
  Object.assign(report.phases.find(p=>p.name==='console-clean-install-acceptance').result,{passed:true,communityCreated:true,auditVerified:true,csrfVerified:true,sessionRevoked:true});
  Object.assign(report.phases.find(p=>p.name==='console-managed-ga-readiness').result,{passed:true,healthy:true,version:'1.1.0',imageId});
  Object.assign(report.phases.find(p=>p.name==='production-ga-capacity-cutover').result,{capacityReleased:true,communitiesCreated:6,botsCreated:11});
  Object.assign(report.phases.at(-1).result,{baselineVersion:'1.0.14',baselineCommit:prev,baselineImageId:'sha256:'+'e'.repeat(64),maintenanceJobsMigrated:true,consoleAcceptance:{passed:true,communityCreated:true,auditVerified:true,csrfVerified:true,sessionRevoked:true},postUpgrade:{id:'new',communityId:'new-community',count:1000,drainMs:300,load:{passed:true,failed:0,succeeded:1000,errors:[],rps:100,p95Ms:25}}});
  const audit={metadata:{vulnerabilities:{high:0,critical:0}}};
  const sbom={bomFormat:'CycloneDX',specVersion:'1.5',metadata:{component:{version}},components:[{name:'nodejs'},{purl:'pkg:deb/debian/libc6@1'}]};
  const containerAudit={ArtifactType:'container_image',Metadata:{ImageID:imageId},Results:[{Class:'os-pkgs',Vulnerabilities:[]}]};
  await writeFile(join(dir,'source.txt'),'committed production source');
  const zipResult=spawnSync('zip',['-q','-j',join(bundle,`${prefix}.zip`),join(dir,'source.txt')]);
  assert.equal(zipResult.status,0);
  for(const [suffix,body] of [['.rehearsal.json',JSON.stringify(report)],['.audit.json',JSON.stringify(audit)],['.sbom.cdx.json',JSON.stringify(sbom)],['.container-audit.json',JSON.stringify(containerAudit)]])await writeFile(join(bundle,prefix+suffix),body);
  const files=await Promise.all(stableSuffixes.map(s=>artifactFingerprint(bundle,prefix+s)));
  files.sort((a,b)=>a.path.localeCompare(b.path));
  const manifest={schema:'cajeerbots.release.manifest.v1',product:'cajeerbots',version,channel:'stable',commit,files};
  manifest.digest=manifestDigest(manifest);
  const bytes=Buffer.from(JSON.stringify(manifest,null,2)+'\n');
  await writeFile(join(bundle,`${prefix}.manifest.json`),bytes);
  await writeFile(join(bundle,`${prefix}.manifest.sig`),signManifest(bytes,privatePem));
  await writeFile(join(bundle,'SHA256SUMS'),[...files.map(f=>`${f.sha256}  ${f.path}`),`${digest(bytes)}  ${prefix}.manifest.json`].join('\n')+'\n');
  await writeFile(join(bundle,'release-public.pem'),publicPem);
  const notesFile=join(dir,'notes.md');await writeFile(notesFile,'Release notes');
  return {dir,bundle,publicKey,notesFile,manifest,imageId,prefix};
}
function mockGitHub(f) {
  const s={release:null,tag:null,calls:[],bytes:new Map()};
  const gh=async args=>{
    s.calls.push(args);
    if(args[0]==='api') {
      if(args[1]==='-X' && args[2]==='POST' && args[3].endsWith('/git/refs')) {
        s.tag={object:{type:'commit',sha:commit}};return JSON.stringify(s.tag);
      }
      if(args[1].includes('/releases/tags/')) {if(s.release===null)throw Object.assign(new Error('HTTP 404'),{status:404});return JSON.stringify(s.release);}
      if(args[1].includes('/git/ref/tags/')) {if(s.tag===null)throw Object.assign(new Error('HTTP 404'),{status:404});return JSON.stringify(s.tag);}
      throw Error('Unexpected API path');
    }
    if(args[0]==='release' && args[1]==='create') {
      s.release={draft:true,tag_name:`v${version}`,target_commitish:commit,assets:[],html_url:'https://example.test/release'};
      s.tag={object:{type:'commit',sha:commit}};return '';
    }
    if(args[0]==='release' && args[1]==='upload') {
      const p=args[3],content=await readFile(p);const name=p.split('/').at(-1);
      if(s.release.assets.some(a=>a.name===name))throw Error('Asset already exists');
      s.bytes.set(name,content);
      s.release.assets.push({name,state:'uploaded',size:content.length,digest:`sha256:${digest(content)}`});return '';
    }
    if(args[0]==='release' && args[1]==='download') {
      const name=args[args.indexOf('--pattern')+1],dir=args[args.indexOf('--dir')+1];
      await writeFile(join(dir,name),s.bytes.get(name));return '';
    }
    if(args[0]==='release' && args[1]==='edit') {s.release.draft=false;return '';}
    throw Error('Unknown gh call: '+args.join(' '));
  };
  return {gh,s};
}

test('publisher verifies signed evidence, local artifacts and their exact source commit',async t=>{
  const f=await fixture(t);const inspected=await inspectBundle(f.bundle,f.publicKey);
  assert.equal(inspected.imageId,f.imageId);assert.equal(inspected.files.length,10);
  const {gh,s}=mockGitHub();
  const result=await publishVerifiedRelease({...f,gh,repo:'CajeerTeam/CajeerBots',commit});
  assert.equal(result.assets,10);assert.equal(s.release.draft,false);
  assert.equal(s.calls.filter(a=>a[0]==='release'&&a[1]==='upload').length,10);
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'CajeerTeam/CajeerBots',commit}),/already published|draft points/);
});
test('resumes incomplete matching draft without overwriting existing assets',async t=>{
  const f=await fixture(t),{gh,s}=mockGitHub();
  s.release={draft:true,tag_name:`v${version}`,target_commitish:commit,assets:[],html_url:'https://example.test/release'};
  s.tag={object:{type:'commit',sha:commit}};
  const name=f.prefix+'.manifest.json',content=await readFile(join(f.bundle,name));
  s.bytes.set(name,content);s.release.assets.push({name,state:'uploaded',size:content.length,digest:`sha256:${digest(content)}`});
  await publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit});
  assert.equal(s.calls.filter(a=>a[0]==='release'&&a[1]==='create').length,0);
  assert.equal(s.calls.filter(a=>a[0]==='release'&&a[1]==='upload').length,9);
});
test('rejects altered, unknown or mismatched remotely uploaded assets',async t=>{
  const f=await fixture(t),{gh,s}=mockGitHub();
  s.release={draft:true,tag_name:`v${version}`,target_commitish:commit,assets:[{name:f.prefix+'.zip',state:'uploaded',size:(await stat(join(f.bundle,f.prefix+'.zip'))).size,digest:`sha256:${'f'.repeat(64)}`}]};
  s.tag={object:{type:'commit',sha:commit}};
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit}),/digest mismatch/);
  s.release.assets=[{name:'unknown.txt',state:'uploaded',size:3,digest:'sha256:bad'}];
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit}),/Unknown asset/);
  s.release.assets=[];s.tag.object.sha='f'.repeat(40);
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit}),/another commit/);
});
test('rejects unexpected source commit, invalid signature and hostile added bundle files before publication',async t=>{
  const f=await fixture(t);const {gh,s}=mockGitHub();
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit:'f'.repeat(40)}),/Source commit/);
  await writeFile(join(f.bundle,'unexpected.secret'),'leak');
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit}),/Unexpected or missing/);
  await rm(join(f.bundle,'unexpected.secret'));
  await writeFile(join(f.bundle,`${f.prefix}.manifest.sig`),'invalid');
  await assert.rejects(publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit}),/Release signature invalid/);
  assert.equal(s.calls.length,0);
});
test('older GitHub API without digest downloads and checks actual bytes',async t=>{
  const f=await fixture(t),{gh,s}=mockGitHub();
  s.release={draft:true,tag_name:`v${version}`,target_commitish:commit,assets:[]};s.tag={object:{type:'commit',sha:commit}};
  const name=f.prefix+'.zip',bytes=await readFile(join(f.bundle,name));s.bytes.set(name,bytes);
  s.release.assets.push({name,size:bytes.length,state:'uploaded'});
  await publishVerifiedRelease({...f,gh,repo:'Org/Repo',commit});
  assert(s.calls.some(a=>a[0]==='release'&&a[1]==='download'));
});

test('GHCR publisher loads exact signed image, pushes once and verifies pulled image digest',async t=>{
  const f=await fixture(t);const calls=[];const registry='ghcr.io/cajeerteam/cajeerbots:1.1.0';
  const docker=async (args,opts={})=>{
    calls.push(args);
    if(args[0]==='load'||args[0]==='tag'||args[0]==='push'||args[0]==='pull')return '';
    if(args[0]==='manifest')return null;
    if(args[0]==='image'&&args[1]==='inspect'&&args.includes('{{.Id}}'))return f.imageId;
    if(args[0]==='image'&&args[1]==='inspect'&&args.includes('{{index .Config.Labels "org.opencontainers.image.revision"}}'))return commit;
    if(args[0]==='image'&&args[1]==='inspect')return JSON.stringify([`ghcr.io/cajeerteam/cajeerbots@sha256:${'f'.repeat(64)}`]);
    throw Error('Unexpected docker command: '+args);
  };
  const result=await publishRuntimeImage({...f,docker,repo:'CajeerTeam/CajeerBots',commit});
  assert.equal(result.image,registry);assert.equal(result.imageId,f.imageId);
  assert.equal(calls.filter(a=>a[0]==='push').length,1);
  assert(calls.some(a=>a[0]==='pull'));
});
test('GHCR publisher refuses to overwrite a registry tag with a different tested image',async t=>{
  const f=await fixture(t);const calls=[];
  const docker=async args=>{
    calls.push(args);
    if(['load','pull'].includes(args[0]))return '';
    if(args[0]==='manifest')return '{}';
    if(args[0]==='image'&&args.includes('{{.Id}}'))return args.at(-1)==='cajeerbots:1.1.0'?f.imageId:'sha256:'+'f'.repeat(64);
    if(args[0]==='image')return commit;
    throw Error('Unexpected docker command');
  };
  await assert.rejects(publishRuntimeImage({...f,docker,repo:'CajeerTeam/CajeerBots',commit}),/already references another image/);
  assert(!calls.some(a=>a[0]==='push'||a[0]==='tag'));
});
