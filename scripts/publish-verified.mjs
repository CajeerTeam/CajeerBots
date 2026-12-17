#!/usr/bin/env node
// Publish only an independently reverified, signed release. Safe to rerun after
// an interrupted DRAFT upload; never overwrite a release, tag, or asset.
import { createHash, createPublicKey } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { createReadStream } from 'node:fs';
import { mkdtemp, readFile, readdir, rm, stat, lstat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { verifyReleaseFiles } from './release-artifacts.mjs';
import { requireStableManifest, readStableEvidence, verifyImageArchive, stableVersion } from './stable-evidence.mjs';

const check = (condition, message) => { if (!condition) throw new Error(message); };
const gitSha = value => /^[a-f0-9]{40}$/.test(value ?? '');
const repoName = value => /^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(value ?? '');

export function ghCommand(args) {
  const result = spawnSync('gh', args, { encoding: 'utf8', timeout: 10 * 60 * 1000, maxBuffer: 8 * 1024 * 1024 });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    const error = new Error(`gh ${args[0]} failed: ${result.stderr?.trim() || result.status}`);
    if (/HTTP 404\b|\b404 Not Found\b/i.test(result.stderr ?? '')) error.status = 404;
    throw error;
  }
  return result.stdout.trim();
}
function json(output) {
  try { return JSON.parse(output); }
  catch { throw new Error('GitHub API did not return valid JSON'); }
}
async function lookup(gh, path) {
  try { return json(await gh(['api', path])); }
  catch (error) { if (error.status === 404) return null; throw error; }
}
async function sha256(path) {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(path)) hash.update(chunk);
  return hash.digest('hex');
}
async function sameFile(a, b) { return (await sha256(a)) === (await sha256(b)); }

export async function inspectBundle(bundle, publicKey, version = stableVersion) {
  const prefix = `cajeerbots-${version}`;
  const trusted = createPublicKey(await readFile(publicKey));
  const included = createPublicKey(await readFile(join(bundle, 'release-public.pem')));
  check(trusted.asymmetricKeyType === 'ed25519' && included.asymmetricKeyType === 'ed25519' && trusted.export({ type: 'spki', format: 'der' }).equals(included.export({ type: 'spki', format: 'der' })), 'Bundle signing public key differs from trusted key');
  const manifest = await verifyReleaseFiles(bundle, `${prefix}.manifest.json`, `${prefix}.manifest.sig`, await readFile(publicKey), version);
  requireStableManifest(manifest, version);
  // Signature binds the source ZIP; also reject an invalid ZIP structure.
  const zip = spawnSync('unzip', ['-tqq', join(bundle, `${prefix}.zip`)], { encoding: 'utf8', timeout: 120000 });
  check(zip.status === 0 && !zip.error, 'Signed source ZIP is not readable');
  const imageId = await readStableEvidence(bundle, manifest.commit, version);
  verifyImageArchive(join(bundle, `${prefix}.image.tar.gz`), imageId, manifest.commit, version);
  const sumLines = [...manifest.files.map(file => `${file.sha256}  ${file.path}`),
    `${await sha256(join(bundle, `${prefix}.manifest.json`))}  ${prefix}.manifest.json`].join('\n') + '\n';
  check((await readFile(join(bundle, 'SHA256SUMS'), 'utf8')) === sumLines, 'SHA256SUMS mismatch');
  const expected = [...manifest.files.map(f => f.path), `${prefix}.manifest.json`, `${prefix}.manifest.sig`, 'SHA256SUMS', 'release-public.pem'].sort();
  check(JSON.stringify((await readdir(bundle)).sort()) === JSON.stringify(expected), 'Unexpected or missing release assets');
  for (const name of expected) {
    const info = await lstat(join(bundle, name));
    check(info.isFile() && !info.isSymbolicLink() && info.size > 0, `Unsafe or empty release asset: ${name}`);
  }
  return { manifest, imageId, files: expected, prefix };
}

async function verifyRemoteAsset(asset, path, tag, repo, gh) {
  const [size, digest] = await Promise.all([stat(path).then(s => s.size), sha256(path)]);
  check(asset?.state === 'uploaded' && asset.size === size, `Uploaded asset missing or wrong size: ${basename(path)}`);
  if (asset.digest) {
    check(asset.digest === `sha256:${digest}`, `Published asset digest mismatch: ${basename(path)}`);
  } else {
    // Older GitHub installations omit asset digest; compare downloaded bytes.
    const temp = await mkdtemp(join(tmpdir(), 'cajeer-release-asset-'));
    try {
      await gh(['release','download',tag,'--repo',repo,'--pattern',basename(path),'--dir',temp]);
      check(await sameFile(path, join(temp, basename(path))), `Published asset bytes mismatch: ${basename(path)}`);
    } finally { await rm(temp, { recursive: true, force: true }); }
  }
}

export async function publishVerifiedRelease({bundle, publicKey, repo, commit, gh = ghCommand, notesFile, version = stableVersion}) {
  check(repoName(repo), 'Expected OWNER/REPO');
  check(gitSha(commit), 'Expected exact 40-character source commit');
  check(version === stableVersion, 'Publisher version does not match the code release version');
  const { manifest, files } = await inspectBundle(bundle, publicKey, version);
  check(manifest.commit === commit, 'Source commit differs from signed manifest');
  const tag = `v${version}`;
  const releasePath = `repos/${repo}/releases/tags/${tag}`;
  const tagPath = `repos/${repo}/git/ref/tags/${tag}`;
  let release = await lookup(gh, releasePath);
  let gitTag = await lookup(gh, tagPath);
  if (gitTag) check(gitTag.object?.type === 'commit' && gitTag.object.sha === commit,
    'Existing tag points to another commit or is annotated');
  if (!release) {
    check(notesFile, 'Release notes file required for new release');
    // Create a lightweight tag at the signed commit before making a draft.
    // If release creation fails, a retry can safely reuse this exact tag.
    if (!gitTag) {
      await gh(['api','-X','POST',`repos/${repo}/git/refs`,'-f',`ref=refs/tags/${tag}`,'-f',`sha=${commit}`]);
      gitTag = await lookup(gh, tagPath);
      check(gitTag?.object?.type === 'commit' && gitTag.object.sha === commit, 'Created Git tag is not the signed commit');
    }
    await gh(['release','create',tag,'--repo',repo,'--draft','--verify-tag','--target',commit,
      '--title',`CajeerBots ${version} — Stable Release`,'--notes-file',notesFile]);
    release = await lookup(gh, releasePath);
    gitTag = await lookup(gh, tagPath);
  }
  check(release?.draft === true && release.tag_name === tag && release.target_commitish === commit,
    'Release already published or draft points to another commit');
  if (gitTag) check(gitTag.object?.type === 'commit' && gitTag.object.sha === commit,
    'Existing tag points to another commit or is annotated');
  check(Array.isArray(release.assets), 'Missing release assets');
  const expectedNames = new Set(files);
  check(release.assets.every(asset => expectedNames.has(asset.name)), 'Unknown asset already attached to draft');
  const present = new Set();
  for (const asset of release.assets) {
    check(!present.has(asset.name), 'Duplicate release asset names'); present.add(asset.name);
    await verifyRemoteAsset(asset, join(bundle, asset.name), tag, repo, gh);
  }
  for (const file of files) {
    if (present.has(file)) continue;
    await gh(['release','upload',tag,join(bundle,file),'--repo',repo]); // no --clobber
    release = await lookup(gh, releasePath);
    check(release?.draft && release.target_commitish === commit, 'Release changed during upload');
    await verifyRemoteAsset(release.assets.find(asset => asset.name === file), join(bundle,file), tag, repo, gh);
  }
  release = await lookup(gh, releasePath);
  check(release?.draft && release.assets?.length === files.length, 'Incomplete release draft');
  for (const file of files) await verifyRemoteAsset(release.assets.find(asset => asset.name === file), join(bundle,file), tag, repo, gh);
  gitTag = await lookup(gh, tagPath);
  check(gitTag?.object?.type === 'commit' && gitTag.object.sha === commit, 'Git tag does not identify signed source commit');
  await gh(['release','edit',tag,'--repo',repo,'--draft=false','--latest']);
  const published = await lookup(gh, releasePath);
  check(published?.draft === false && published.tag_name === tag && published.target_commitish === commit,
    'Published release status/commit mismatch');
  check(published.assets?.length === files.length, 'Published release lost assets');
  return { tag, commit, assets: files.length, url: published.html_url ?? '' };
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const [bundle, publicKey, notesFile] = process.argv.slice(2);
  if (!bundle || !publicKey || !notesFile) throw new Error('Usage: publish-verified.mjs BUNDLE_DIR TRUSTED_PUBLIC_KEY.pem RELEASE_NOTES.md');
  const repo = process.env.GITHUB_REPOSITORY, commit = process.env.GITHUB_SHA;
  check(process.env.GITHUB_REF === 'refs/heads/main', 'Publishing is restricted to main');
  check(process.env.GITHUB_EVENT_NAME === 'workflow_dispatch', 'Publishing must be explicitly dispatched');
  const result = await publishVerifiedRelease({ bundle, publicKey, notesFile, repo, commit });
  console.log(JSON.stringify({ published: true, ...result }));
}
