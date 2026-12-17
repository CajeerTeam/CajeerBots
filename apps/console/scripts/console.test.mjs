import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { createConsoleHandler } from '../server.mjs';
import { spawnSync } from 'node:child_process';

const initialBuild = spawnSync(process.execPath, ['scripts/build.mjs'], { cwd: new URL('../', import.meta.url), encoding: 'utf8' });
assert.equal(initialBuild.status, 0, initialBuild.stderr);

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
    if (req.url==='/api/system/report') return send(200,{version:'1.0.12'});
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
  assert(upstreamRequests.filter(x=>x.path.startsWith('/api/secrets')).every(x=>x.path === '/api/secrets' && x.method === 'GET')); // metadata-only read is permitted in 1.0.12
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

test('Bot Management: authenticated create, rotate, edit, enable/disable, RBAC, Origin and CSRF', async t => {
  const requests = [];
  let permissionDenied = false;
  const backend = createServer(async(req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const raw=Buffer.concat(chunks).toString();const body=raw?JSON.parse(raw):null;
    requests.push({path:req.url,method:req.method,body,authorization:req.headers.authorization});
    const send=(status,value)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(value));};
    if(req.url==='/api/auth/login')return send(200,{accessToken:'access-9',refreshToken:'refresh-9',account,accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});
    if(req.headers.authorization!=='Bearer access-9')return send(401,{message:'Invalid login'});
    if(req.url==='/api/auth/me')return send(200,{account,principal});
    if(permissionDenied)return send(403,{message:'Access denied'});
    if(req.url==='/api/communities/com-1/bot-runtime/status')return send(200,[{accountId:'bot-1',runtime:{status:'running',stale:false}}]);
    if(req.url==='/api/communities/com-1/bot-runtime/accounts/bot-1/webhook-url')return send(200,{url:'https://bot.example.org/runtime/webhooks/telegram/bot-1'});
    if(req.url==='/api/communities/com-1/bot-accounts/connect'&&req.method==='POST')return send(201,{id:'bot-1',provider:body.provider,externalId:'123',isActive:false});
    if(req.url==='/api/communities/com-1/bot-accounts/bot-1/credentials'&&req.method==='POST')return send(201,{id:'bot-1',isActive:true});
    if(req.url==='/api/communities/com-1/bot-accounts/bot-1'&&req.method==='PATCH')return send(200,{id:'bot-1',mode:body.mode});
    if(/^\/api\/communities\/com-1\/bot-accounts\/bot-1\/(enable|disable)$/.test(req.url))return send(201,{id:'bot-1',isActive:req.url.endsWith('enable')});
    return send(404,{message:'not found'});
  });
  const apiUrl=await listen(backend);t.after(()=>close(backend));
  const listener=createServer();const origin=await listen(listener);t.after(()=>close(listener));
  listener.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:apiUrl,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const request=(path,init={})=>fetch(origin+path,{redirect:'manual',...init});
  const jar={};
  let res=await request('/console/api/session/login',{method:'POST',headers:{origin,'content-type':'application/json'},body:JSON.stringify({email:account.email,password:'correct-password'})});
  assert.equal(res.status,200);cookieJar(res,jar);
  res=await request('/console/api/session',{headers:{cookie:cookieHeader(jar)}});assert.equal(res.status,200);
  const csrf=(await res.json()).csrfToken;
  const action=(path,method,body,headers={})=>request('/console/api/bots/'+path,{method,headers:{origin,cookie:cookieHeader(jar),'x-csrf-token':csrf,'content-type':'application/json',...headers},body:JSON.stringify(body)});
  res=await request('/console/bots');assert.equal(res.status,200);
  for(const path of ['/console/api/data/communities/com-1/bot-runtime/status','/console/api/data/communities/com-1/bot-runtime/accounts/bot-1/webhook-url']){
    res=await request(path,{headers:{cookie:cookieHeader(jar)}});assert.equal(res.status,200,path);
  }
  res=await action('com-1/connect','POST',{provider:'telegram',mode:'polling',token:'long-token-not-a-real-credential'});assert.equal(res.status,201);
  assert(!JSON.stringify(await res.json()).includes('long-token'));
  res=await action('com-1/bot-1/credentials','POST',{token:'replacement-token'});assert.equal(res.status,201);
  res=await action('com-1/bot-1','PATCH',{mode:'webhook',username:'Test Bot'});assert.equal(res.status,200);
  for(const operation of ['enable','disable']){res=await action('com-1/bot-1/'+operation,'POST',{});assert.equal(res.status,201);}
  assert.equal(requests.filter(r=>r.path.includes('/bot-accounts/')&&r.method!=='GET').length,5);
  assert(requests.every(r=>!r.path.includes('bot-accounts/')||r.authorization==='Bearer access-9'));
  res=await action('com-1/connect','POST',{provider:'telegram',token:'token-token',isActive:true});assert.equal(res.status,400);
  res=await action('com-1/bot-1','PATCH',{tokenRef:'env:JWT_SECRET'});assert.equal(res.status,400);
  res=await action('com-1/bot-1/enable','POST',{}, {'origin':'https://evil.example'});assert.equal(res.status,403);
  res=await action('com-1/bot-1/enable','POST',{}, {'x-csrf-token':'invalid'});assert.equal(res.status,403);
  res=await action('../secrets','POST',{value:'bad'});assert.equal(res.status,404);
  permissionDenied=true;res=await action('com-1/bot-1/disable','POST',{});assert.equal(res.status,403);
  assert(!requests.some(r=>r.path.includes('secrets')));
});
