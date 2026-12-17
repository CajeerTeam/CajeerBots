#!/usr/bin/env node
// Offline, verified, fail-closed backup cycle for the bundled Compose instance.
// This intentionally incurs downtime: instance-ops stops all writers for a
// consistent PostgreSQL/Redis/local-volume snapshot.
import { spawnSync } from 'node:child_process';
import { lstatSync, mkdirSync, readdirSync, rmSync, readFileSync, realpathSync } from 'node:fs';
import { join, resolve, relative, isAbsolute } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { randomBytes } from 'node:crypto';
import { verifyBackup } from './instance-ops.mjs';

const root = fileURLToPath(new URL('../', import.meta.url));
function assert(value, message) { if (!value) throw new Error(message); }
function runInstance(args) {
  const result = spawnSync(process.execPath, [join(root, 'scripts/instance-ops.mjs'), ...args], { cwd: root, stdio: 'inherit', timeout: 60 * 60 * 1000 });
  if (result.error || result.status !== 0) throw new Error(`Instance ${args[0]} failed: ${result.error?.message ?? result.status ?? result.signal}`);
}
function secureDirectory(path) {
  const stat = lstatSync(path);
  assert(stat.isDirectory() && !stat.isSymbolicLink() && (stat.mode & 0o077) === 0, 'Backup directory must be private (0700), real and not a symlink');
}
function safeOutsideRepo(path) {
  const relativePath = relative(root, path);
  assert((relativePath === '..' || relativePath.startsWith('../')) && !isAbsolute(relativePath), 'Backups cannot be stored inside the repository/build context');
}
export function backupCandidates(base) {
  secureDirectory(base);
  return readdirSync(base, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && /^backup-\d{8}T\d{6}Z-[a-f0-9]{12}$/.test(entry.name))
    .map((entry) => join(base, entry.name)).sort().reverse();
}
export async function rotateBackups({ project, envFile, image, destinationRoot, keep = 7, now = new Date() }, { run = runInstance, verify = verifyBackup } = {}) {
  assert(/^[a-z0-9][a-z0-9_-]*$/.test(project), 'Invalid Compose project');
  assert(typeof image === 'string' && image.length > 0 && !/\s/.test(image), 'Invalid Docker image');
  assert(Number.isInteger(keep) && keep >= 2 && keep <= 365, 'Retention must be 2–365 complete backups');
  const env = resolve(envFile);
  const envStat = lstatSync(env);
  assert(envStat.isFile() && !envStat.isSymbolicLink() && (envStat.mode & 0o077) === 0, 'Environment file must be private (0600)');
  const base = resolve(destinationRoot);
  safeOutsideRepo(base);
  mkdirSync(base, { recursive: true, mode: 0o700 });
  secureDirectory(base);
  assert(realpathSync(base) === base, 'Backup path must not use symlinks');
  const version = readFileSync(join(root, 'VERSION'), 'utf8').trim();
  const timestamp = now.toISOString().replace(/[-:]/g, '').slice(0, 15) + 'Z';
  const destination = join(base, `backup-${timestamp}-${randomBytes(6).toString('hex')}`);
  let failure;
  let verified;
  try {
    await run(['backup', project, env, image, destination]);
    verified = await verify(destination);
    assert(verified.project === project && verified.version === version, 'Backup identity does not match the running source');
  } catch (error) { failure = error; }
  // The backup command leaves writers stopped. Always attempt to start again,
  // including when dumping or verifying fails after the quiesce step.
  try { await run(['start', project, env, image, version]); }
  catch (error) { failure = failure ? new AggregateError([failure, error], 'Backup failed and instance restart also failed') : error; }
  if (failure) throw failure;
  // Never delete any backup until the newest was verified and services restarted.
  const candidates = backupCandidates(base);
  for (const candidate of candidates) {
    const manifest = await verify(candidate);
    assert(manifest.project === project && manifest.version && manifest.files, `Invalid retained backup: ${candidate}`);
  }
  const removed = [];
  for (const candidate of candidates.slice(keep)) {
    rmSync(candidate, { recursive: true });
    removed.push(candidate);
  }
  return { backup: destination, version, verified: true, restarted: true, retained: Math.min(keep, candidates.length), deleted: removed.length };
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const [project, envFile, image, destinationRoot, keep = '7'] = process.argv.slice(2);
  if (!project || !envFile || !image || !destinationRoot) {
    console.error('Usage: backup-rotate.mjs PROJECT ENV IMAGE DESTINATION_ROOT [KEEP=7]'); process.exitCode = 2;
  } else {
    rotateBackups({ project, envFile, image, destinationRoot, keep: Number(keep) })
      .then(result => console.log(JSON.stringify(result)))
      .catch(error => { console.error(error.message); process.exitCode = 1; });
  }
}
