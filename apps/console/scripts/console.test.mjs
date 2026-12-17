import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { createConsoleHandler } from '../server.mjs';
import { spawnSync } from 'node:child_process';

function listen(server) { return new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve(`http://127.0.0.1:${server.address().port}`))); }
function close(server) { return new Promise(resolve => server.close(resolve)); }
function cookieJar(response, jar) { for (const header of response.headers.getSetCookie()) { const entry = header.split(';')[0]; const i = entry.indexOf('='); jar[entry.slice(0,i)] = entry.slice(i+1); } }
const cookieHeader = jar => Object.entries(jar).map(([k,v])=>`${k}=${v}`).join('; ');

const account = { id: 'admin-1', email: 'admin@example.org', displayName: 'Администратор', scopes: ['*'], isActive: true, twoFactorEnabled: true };
const principal = { id: 'admin-1', type: 'user', scopes: ['*'] };

test('Console Core: login, refresh rotation, RBAC proxy, sessions, CSRF, logout and static UI', async t => {
  const upstreamRequests = [];
  const upstream = createServer(async (req, res) => {
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : null;
    upstreamRequests.push({ path:req.url, method:req.method, body, authorization:req.headers.authorization });
    const send=(code,result)=>{res.writeHead(code,{'content-type':'application/json'});res.end(JSON.stringify(result));};
    if(req.url==='/api/auth/login') {
      if (body.email!=='admin@example.org'||body.password!=='correct-password'||body.code!=='123456') return send(401,{message:'Invalid credentials'});
      return send(201,{ account, accessToken:'access-1', refreshToken:'refresh-1', accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString() });
    }
    if (req.url==='/api/auth/refresh') {
      if (body.refreshToken!=='refresh-1') return send(401,{message:'Invalid refresh'});
      return send(201,{ accessToken:'access-2',refreshToken:'refresh-2', accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(), refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString() });
    }
    if (req.url==='/api/auth/logout') return send(201,{ revoked:true });
    if (req.headers.authorization==='Bearer access-1') return send(401,{message:'expired'});
    if (req.headers.authorization!=='Bearer access-2') return send(401,{message:'not authorized'});
    if (req.url==='/api/auth/me') return send(200,{account,principal});
    if (req.url==='/api/communities') return send(200,[{id:'com-1',title:'Cajeer',slug:'cajeer'}]);
    if (req.url==='/api/communities/com-1/bot-accounts') return send(200,[{id:'bot-1',provider:'telegram',isActive:true}]);
    if (req.url==='/api/auth/sessions') return send(200,[{id:'ses-1',accountId:'admin-1',expiresAt:new Date(Date.now()+86400e3).toISOString()}]);
    if (req.url==='/api/health') return send(200,{status:'ok',checks:{database:{status:'ok'}}});
    if (req.url==='/api/system/report') return send(200,{version:'1.0.8'});
    return send(404,{message:'not found'});
  });
  const apiUrl=await listen(upstream); t.after(()=>close(upstream));
  const listener=createServer();
  const origin=await listen(listener); t.after(()=>close(listener));
  listener.on('request', createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:apiUrl,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const request=(path, init={})=>fetch(origin+path,{redirect:'manual',...init});
  const jar={};
  let res=await request('/console/'); assert.equal(res.status,200); assert.match(await res.text(),/Management Console/);
  assert.match(res.headers.get('content-security-policy'),/script-src 'self'/);
  res=await request('/console/app.js');assert.equal(res.status,200); assert.match(await res.text(),/renderLogin/);
  res=await request('/console/api/data/communities');assert.equal(res.status,401);
  res=await request('/console/api/session/login',{method:'POST',headers:{origin:'https://evil.example','content-type':'application/json'},body:JSON.stringify({email:account.email,password:'correct-password',code:'123456'})});assert.equal(res.status,403);
  res=await request('/console/api/session/login',{method:'POST',headers:{origin,'content-type':'application/json'},body:JSON.stringify({email:account.email,password:'correct-password',code:'123456'})});
  assert.equal(res.status,200);let login=await res.json(); assert.equal(login.account.id,account.id); assert(!JSON.stringify(login).includes('refresh-1'));cookieJar(res,jar);
  assert(jar.cajeer_console_access && jar.cajeer_console_refresh);
  assert(res.headers.getSetCookie().every(cookie=>/HttpOnly; SameSite=Strict/.test(cookie)));
  res=await request('/console/api/session',{headers:{cookie:cookieHeader(jar)}});assert.equal(res.status,200);cookieJar(res,jar);
  let current=await res.json();assert.equal(current.account.email,account.email);assert.equal(jar.cajeer_console_refresh,'refresh-2');
  assert.notEqual(current.csrfToken,login.csrfToken);
  const routes=['/console/api/data/communities','/console/api/data/communities/com-1/bot-accounts','/console/api/data/sessions','/console/api/data/health','/console/api/data/system'];
  for(const path of routes){res=await request(path,{headers:{cookie:cookieHeader(jar)}});assert.equal(res.status,200,path);}
  res=await request('/console/api/data/secrets',{headers:{cookie:cookieHeader(jar)}});assert.equal(res.status,404);
  res=await request('/console/api/data/communities/%2E%2E/bot-accounts',{headers:{cookie:cookieHeader(jar)}});assert.equal(res.status,404);
  res=await request('/console/api/session/logout',{method:'POST',headers:{origin,cookie:cookieHeader(jar),'x-csrf-token':login.csrfToken,'content-type':'application/json'},body:'{}'});assert.equal(res.status,403);
  res=await request('/console/api/session/logout',{method:'POST',headers:{origin,cookie:cookieHeader(jar),'x-csrf-token':current.csrfToken,'content-type':'application/json'},body:'{}'});assert.equal(res.status,204); assert(res.headers.getSetCookie().every(x=>x.includes('Max-Age=0')));
  assert(upstreamRequests.some(x=>x.path==='/api/auth/logout'&&x.body.refreshToken==='refresh-2'));
  assert(!upstreamRequests.some(x=>x.path.includes('secrets')));
});

test('Production config rejects insecure public origins and arbitrary URLs',()=>{
  assert.throws(()=>createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:'http://example.org',CONSOLE_API_URL:'http://127.0.0.1:3000',CONSOLE_ALLOW_INSECURE_COOKIES:'true'}),/HTTPS/);
  assert.throws(()=>createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:'https://example.org/console',CONSOLE_API_URL:'http://127.0.0.1:3000'}),/origin/);
  assert.doesNotThrow(()=>createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:'https://console.example.org',CONSOLE_API_URL:'http://api:3000'}));
});

test('Console assets build and Node syntax are production executable',()=>{
  const build=spawnSync(process.execPath,['scripts/build.mjs'],{cwd:new URL('../',import.meta.url),encoding:'utf8'});
  assert.equal(build.status,0,build.stderr);
  for(const file of ['server.mjs','public/app.js']){
    const result=spawnSync(process.execPath,['--check',file],{cwd:new URL('../',import.meta.url),encoding:'utf8'});
    assert.equal(result.status,0,result.stderr);
  }
});
