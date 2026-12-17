import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { createConsoleHandler } from '../server.mjs';

// A real Chromium DOM test: JavaScript modules, CSP, HttpOnly cookies, navigation,
// rendering and logout all execute in an actual browser, not a simulated DOM.
const candidates = [process.env.CAJEER_CHROME_BIN, 'chromium', 'chromium-browser', 'google-chrome', 'google-chrome-stable'].filter(Boolean);
const chrome = candidates.find(name => spawnSync('which', [name], { encoding: 'utf8' }).status === 0);
const listen = server => new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server => new Promise(resolve => {server.close(resolve);server.closeAllConnections();});
const json = (res, status, value) => { res.writeHead(status, {'content-type':'application/json'}); res.end(JSON.stringify(value)); };

async function openBrowser(url, t) {
  assert(chrome, 'Chromium/Chrome is required for the browser acceptance gate');
  const dir = await mkdtemp(join(tmpdir(), 'cajeer-chromium-'));
  const child = spawn(chrome, [
    '--headless=new','--no-sandbox','--disable-dev-shm-usage','--disable-gpu',
    '--no-first-run','--disable-background-networking','--disable-extensions', '--no-proxy-server','--proxy-bypass-list=*',
    '--no-default-browser-check',`--user-data-dir=${dir}`,'--remote-debugging-port=0',
    '--remote-allow-origins=*', 'about:blank',
  ], { stdio: 'ignore' });
  t.after(async () => { child.kill('SIGKILL'); await rm(dir, {recursive:true,force:true,maxRetries:5,retryDelay:100}); });
  let port;
  for (let i=0;i<100;i++) {
    if (child.exitCode !== null) throw Error(`Chromium exited: ${child.exitCode}`);
    try { port = Number((await readFile(join(dir,'DevToolsActivePort'),'utf8')).split('\n')[0]); break; } catch { await sleep(100); }
  }
  assert(port, 'Chromium remote debugging port not ready');
  const targets = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json();
  const page = targets.find(x => x.type === 'page');
  assert(page?.webSocketDebuggerUrl, 'No Chromium page');
  const socket = new WebSocket(page.webSocketDebuggerUrl);
  await new Promise((resolve,reject) => { socket.addEventListener('open',resolve,{once:true}); socket.addEventListener('error',reject,{once:true}); });
  t.after(() => socket.close());
  let nextId = 0;
  const pending = new Map();
  socket.addEventListener('message', event => {
    const data = JSON.parse(String(event.data));
    if (!data.id) return;
    const request = pending.get(data.id);
    if (request) { pending.delete(data.id); data.error ? request.reject(Error(data.error.message)) : request.resolve(data.result); }
  });
  async function send(method, params={}) {
    const id=++nextId;
    return Promise.race([
      new Promise((resolve,reject)=>{pending.set(id,{resolve,reject});socket.send(JSON.stringify({id,method,params}));}),
      sleep(10000).then(()=>{pending.delete(id);throw Error(`CDP timeout: ${method}`);}),
    ]);
  }
  const evaluate = async expression => {
    const r = await send('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});
    if (r.exceptionDetails) throw Error(`Browser execution failed: ${r.exceptionDetails.text}`);
    return r.result.value;
  };
  async function until(expression, message, timeout=10000) {
    for (let i=0;i<timeout/100;i++) { const value=await evaluate(expression);if(value)return value;await sleep(100); }
    throw Error(`Browser acceptance timeout: ${message}; DOM=${String(await evaluate('document.body.innerText')).slice(0,400)}`);
  }
  await send('Page.enable');
  await send('Runtime.enable');
  await send('Page.navigate',{url});
  await until('document.querySelector("form.login-card") !== null','login form');
  return { evaluate, until };
}

test('1.0.14: real Chromium login, authorized navigation, escaped data, forbidden mutation and logout', {timeout: 45000}, async t => {
  const built=spawnSync(process.execPath,['scripts/build.mjs'],{cwd:new URL('../',import.meta.url),encoding:'utf8'});
  assert.equal(built.status,0,built.stderr);
  const audit=[];
  const upstream=createServer(async(req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const body=chunks.length?JSON.parse(Buffer.concat(chunks).toString()):{};
    audit.push({path:req.url,method:req.method,authorized:req.headers.authorization=== 'Bearer browser-access'});
    if (req.url==='/api/auth/login') {
      if (body.password!=='safe-browser-password') return json(res,401,{error:'Unauthorized'});
      return json(res,201,{account:{id:'qa',email:'qa@example.org',scopes:['*']},accessToken:'browser-access',refreshToken:'browser-refresh',accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});
    }
    if (req.url==='/api/auth/logout') return json(res,200,{ok:true});
    if (req.headers.authorization!=='Bearer browser-access') return json(res,401,{error:'Unauthorized'});
    if (req.url==='/api/auth/me')return json(res,200,{account:{id:'qa',email:'qa@example.org',scopes:['*']},principal:{scopes:['*']}});
    if (req.url==='/api/communities')return json(res,200,[{id:'com1',slug:'test',title:'<img src=x onerror=alert(1)>',language:'ru'}]);
    if (req.url==='/api/communities/com1/bot-accounts')return json(res,200,[{id:'b1',provider:'telegram',username:'QA Bot',isActive:true}]);
    if (req.url==='/api/communities/com1/bot-runtime/status')return json(res,200,[{accountId:'b1',status:'running',stale:false}]);
    if (req.url==='/api/health')return json(res,200,{status:'ok',checks:{database:{status:'ok'}}});
    if (req.url==='/api/system/report')return json(res,200,{version:'1.0.14'});
    if (req.url==='/api/observability/summary')return json(res,200,{activeAlertRules:0});
    if (req.url==='/api/observability/incidents')return json(res,200,[]);
    if (req.url==='/api/auth/sessions')return json(res,200,[]);
    return json(res,404,{error:'Not found'});
  });
  const api=await listen(upstream);t.after(()=>close(upstream));
  const frontend=createServer();const origin=await listen(frontend);t.after(()=>close(frontend));
  frontend.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:api,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const {evaluate,until}=await openBrowser(origin+'/console/',t);
  await evaluate(`(() => {document.querySelector('input[name=email]').value='qa@example.org'; document.querySelector('input[name=password]').value='safe-browser-password'; document.querySelector('form').requestSubmit();})()`);
  await until('location.pathname === "/console/overview" && document.body.innerText.includes("Обзор платформы")','authenticated dashboard');
  await until('document.body.innerText.includes("1.0.14")','real version from upstream');
  assert.equal(await evaluate('document.cookie.includes("cajeer_console")'),false,'Tokens must remain HttpOnly');
  await evaluate(`document.querySelector('a[href="/console/communities"]').click()`);
  await until('document.body.innerText.includes("<img src=x onerror=alert(1)>")','community text rendered');
  assert.equal(await evaluate('document.querySelector("img[src=x]") !== null'),false,'Untrusted community data must be inert text');
  await evaluate(`document.querySelector('a[href="/console/bots"]').click()`);
  await until('document.body.innerText.includes("QA Bot")','real bot account rendered');
  const denial=await evaluate(`(async()=>{const r=await fetch('/console/api/communities/',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({slug:'bad',title:'Bad'})});return r.status})()`);
  assert.equal(denial,403,'Same-origin write without CSRF must be denied');
  await evaluate(`Array.from(document.querySelectorAll('button')).find(b=>b.textContent.includes('Выйти')).click()`);
  await until('location.pathname === "/console/login" && document.querySelector("form.login-card") !== null','logout');
  assert.equal((await fetch(origin+'/console/api/data/communities')).status,401,'Anonymous access must be denied');
  assert(audit.some(entry=>entry.path==='/api/auth/logout'));
  assert(audit.some(entry=>entry.path==='/api/communities/com1/bot-accounts'&&entry.authorized));
});
