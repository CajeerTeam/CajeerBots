import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawnSync } from 'node:child_process';
import { createConsoleHandler } from '../apps/console/server.mjs';
import { productionServices } from './instance-ops.mjs';

const listen = server => new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server => new Promise(resolve => {server.close(resolve);server.closeAllConnections();});

test('1.1.1: Console readiness verifies built frontend and live API health, fails closed', async t => {
  const build = spawnSync(process.execPath, ['apps/console/scripts/build.mjs'], {encoding:'utf8'});
  assert.equal(build.status,0,build.stderr);
  let healthy=true;
  const api=createServer((req,res)=>{
    const status=healthy?200:503;
    res.writeHead(status,{'content-type':'application/json'});
    res.end(JSON.stringify({status:healthy?'ok':'down'}));
  });
  const apiUrl=await listen(api);t.after(()=>close(api));
  const frontend=createServer();
  const origin=await listen(frontend);t.after(()=>close(frontend));
  frontend.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:apiUrl,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  let r=await fetch(`${origin}/console/health`);
  assert.equal(r.status,200);assert.deepEqual(await r.json(),{status:'ok'});
  healthy=false;
  r=await fetch(`${origin}/console/health`);
  assert.equal(r.status,503);assert.deepEqual(await r.json(),{status:'unavailable'});
  r=await fetch(`${origin}/console/api/data/communities`);
  assert.equal(r.status,401,'Readiness must not grant an authenticated session');
  r=await fetch(`${origin}/console/health`,{method:'POST'});
  assert.equal(r.status,405,'Readiness must be read-only');
});

test('1.1.1: Console is required by managed GA lifecycle, old RC6 restore remains compatible',()=>{
  assert.deepEqual(productionServices('1.1.1'),['api','bot-runtime','worker','console']);
  for(const version of ['1.0.0-rc.6','1.0.0','1.0.14'])
    assert.deepEqual(productionServices(version),['api','bot-runtime','worker']);
});
