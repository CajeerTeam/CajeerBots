import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { createConsoleHandler } from '../server.mjs';
import { spawnSync } from 'node:child_process';

const build = spawnSync(process.execPath, ['scripts/build.mjs'], { cwd:new URL('../',import.meta.url), encoding:'utf8' });
assert.equal(build.status,0,build.stderr);
const listen = server => new Promise(resolve => server.listen(0,'127.0.0.1',()=>resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server => new Promise(resolve => server.close(resolve));
function rememberCookies(response, jar) {
  for(const entry of response.headers.getSetCookie()) {
    const [pair] = entry.split(';');const index=pair.indexOf('=');jar[pair.slice(0,index)]=pair.slice(index+1);
  }
}
const cookieHeader = jar=>Object.entries(jar).map(([k,v])=>`${k}=${v}`).join('; ');

test('1.0.14 Settings & Operations: real HTTP gateway protects writes, scopes and secrets',async t=>{
  const received=[];let denied=false;
  const upstream=createServer(async(req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const body=chunks.length?JSON.parse(Buffer.concat(chunks).toString()):null;
    received.push({method:req.method,path:req.url,body});
    const respond=(status,payload)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(payload));};
    if(req.url==='/api/auth/login')return respond(201,{account:{id:'a',email:'a@example.org',scopes:['*']},accessToken:'access',refreshToken:'refresh',accessTokenExpiresAt:new Date(Date.now()+60e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});
    if(req.headers.authorization!=='Bearer access')return respond(401,{message:'Invalid session'});
    if(req.url==='/api/auth/me')return respond(200,{account:{id:'a',email:'a@example.org',scopes:['*']},principal:{id:'a',type:'admin',scopes:['*']}});
    if(denied)return respond(403,{message:'Insufficient permission'});
    if(req.url==='/api/communities/c1/settings')return respond(200,[{key:'theme',value:{color:'blue'}},{key:'danger',value:'must-be-omitted'}]);
    if(req.url==='/api/communities/c1/settings/theme' && req.method==='GET')return respond(200,{key:'theme',value:{color:'blue'}});
    if(req.url==='/api/communities/c1/settings/theme/history')return respond(200,[{id:'h',createdAt:'2026-12-18T00:00:00Z',actorId:'a',reason:'change',oldValue:'hidden-previous-secret',newValue:'hidden-new-secret'}]);
    if(req.url==='/api/communities/c1/settings/theme' && req.method==='PUT')return respond(200,{key:'theme',value:body.value});
    if(req.url==='/api/secrets' && req.method==='GET')return respond(200,[{key:'smtp.password',description:'SMTP',version:2,updatedAt:new Date().toISOString(),ciphertext:'private-ciphertext',value:'raw-secret'}]);
    if(req.url==='/api/secrets/smtp.password/history')return respond(200,[{version:1,actorId:'a',createdAt:'2026-12-18T00:00:00Z',ciphertext:'old-private',reason:'rotation'}]);
    if(req.url==='/api/secrets' && req.method==='POST')return respond(201,{key:body.key,version:1});
    if(req.url==='/api/secrets/smtp.password/rotate' && req.method==='POST')return respond(201,{key:'smtp.password',version:3});
    if(req.url==='/api/system/diagnostics')return respond(200,{status:'ok',checks:{database:{status:'ok'}}});
    if(req.url==='/api/observability/summary')return respond(200,{status:'ok',probes:[],incidents:[]});
    if(req.url==='/api/observability/incidents')return respond(200,[]);
    if(req.url==='/api/observability/probes')return respond(200,[{code:'database',status:'up'}]);
    if(req.url==='/api/observability/collect')return respond(201,{snapshot:{inserted:3}});
    if(req.url==='/api/observability/probes/database/run')return respond(201,{status:'up'});
    if(req.url==='/api/audit')return respond(200,[{id:'log1',action:'setting.upsert',resource:'setting',createdAt:new Date().toISOString(),metadata:{password:'raw-secret'}}]);
    return respond(404,{message:'Not found'});
  });
  const apiUrl=await listen(upstream);t.after(()=>close(upstream));
  const consoleServer=createServer();const origin=await listen(consoleServer);t.after(()=>close(consoleServer));
  consoleServer.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:apiUrl,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const request=(path,init={})=>fetch(origin+'/console/api/'+path,{redirect:'manual',...init});
  const jar={};
  let res=await request('session/login',{method:'POST',headers:{origin,'content-type':'application/json'},body:JSON.stringify({email:'a@example.org',password:'good'})});
  assert.equal(res.status,200);const login=await res.json();rememberCookies(res,jar);
  const headers=()=>({cookie:cookieHeader(jar)});
  const mutate=(path,method,body,overrides={})=>request('operations/'+path,{method,headers:{origin,'content-type':'application/json','x-csrf-token':login.csrfToken,...headers(),...overrides},body:JSON.stringify(body)});
  for(const page of ['settings','secrets','diagnostics']){res=await fetch(origin+'/console/'+page);assert.equal(res.status,200,page);}
  for(const path of ['data/system/diagnostics','data/observability/summary','data/observability/incidents','data/observability/probes']){
    res=await request(path,{headers:headers()});assert.equal(res.status,200,path);
  }
  res=await request('data/communities/c1/settings',{headers:headers()});assert.equal(res.status,200);assert.deepEqual(await res.json(),[{key:'theme'},{key:'danger'}]);
  res=await request('data/communities/c1/settings/theme',{headers:headers()});assert.deepEqual((await res.json()).value,{color:'blue'});
  res=await request('data/communities/c1/settings/theme/history',{headers:headers()});const history=await res.json();assert.equal(history.length,1);assert(!JSON.stringify(history).includes('secret'));
  res=await mutate('communities/c1/settings/theme','PUT',{value:{color:'green'},reason:'rotate'});assert.equal(res.status,200);
  res=await request('data/secrets',{headers:headers()});assert.equal(res.status,200);assert(!JSON.stringify(await res.json()).includes('raw-secret'));
  res=await request('data/secrets/smtp.password/history',{headers:headers()});assert(!JSON.stringify(await res.json()).includes('old-private'));
  res=await mutate('secrets','POST',{key:'new.secret',value:'fresh-secret',reason:'initial'});assert.equal(res.status,201);
  res=await mutate('secrets/smtp.password/rotate','POST',{value:'new-value',reason:'scheduled'});assert.equal(res.status,201);
  res=await mutate('observability/collect','POST',{});assert.equal(res.status,201);
  res=await mutate('observability/probes/database/run','POST',{});assert.equal(res.status,201);
  res=await request('data/audit',{headers:headers()});assert(!JSON.stringify(await res.json()).includes('raw-secret'));
  const blocked=[
    ['secrets/smtp.password/value','POST',{}], ['secrets/smtp.password','DELETE',{}],
    ['observability/probes/../secrets/run','POST',{}],['communities/c2/settings/theme','PUT',{value:undefined}],
    ['communities/c1/settings/theme','PUT',{value:'x'.repeat(7000)}],
    ['secrets/smtp.password/rotate','POST',{value:'secret',reveal:true}],
    ['observability/collect','POST',{includeDiagnostics:false}],
  ];
  let before=received.length;
  for(const [path,method,body] of blocked){res=await mutate(path,method,body);assert([400,404,405].includes(res.status),`${path}:${res.status}`);}
  assert.equal(received.length,before);
  res=await mutate('communities/c1/settings/theme','PUT',{value:123},{'x-csrf-token':'broken'});assert.equal(res.status,403);
  res=await mutate('secrets','POST',{key:'other.key',value:'x'},{origin:'https://evil.invalid'});assert.equal(res.status,403);
  res=await request('data/secrets/smtp.password/value',{headers:headers()});assert.equal(res.status,404);
  denied=true;
  res=await mutate('secrets/smtp.password/rotate','POST',{value:'some-new-value'});assert.equal(res.status,403);
  res=await request('data/system/diagnostics',{headers:headers()});assert.equal(res.status,403);
  assert(!received.some(x=>x.path.includes('/value')));
});
