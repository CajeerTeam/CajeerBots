import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { createConsoleHandler } from '../server.mjs';
import { spawnSync } from 'node:child_process';

const initialBuild = spawnSync(process.execPath,['scripts/build.mjs'],{cwd:new URL('../',import.meta.url),encoding:'utf8'});
assert.equal(initialBuild.status,0,initialBuild.stderr);
const listen = server => new Promise(resolve=>server.listen(0,'127.0.0.1',()=>resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server=>new Promise(resolve=>server.close(resolve));
function cookies(response) { return response.headers.getSetCookie().map(s=>s.split(';')[0]).join('; '); }
const json=(response,status,value)=>{response.writeHead(status,{'content-type':'application/json'});response.end(JSON.stringify(value));};

test('AI Console: live upstream routes, authenticated session, CSRF, Origin, validation and no arbitrary proxy',async t=>{
  const upstreamRequests=[];
  const upstream=createServer(async (req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const body=chunks.length?JSON.parse(Buffer.concat(chunks).toString('utf8')):null;
    upstreamRequests.push({path:req.url,method:req.method,body});
    if(req.url==='/api/auth/login')return json(res,201,{account:{id:'a',email:'a@example.org',scopes:['*']},accessToken:'access',refreshToken:'refresh',accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});
    if(req.headers.authorization!=='Bearer access')return json(res,401,{message:'Unauthorized'});
    if(req.url==='/api/auth/me')return json(res,200,{principal:{id:'a',scopes:['*']},account:{id:'a',email:'a@example.org',scopes:['*']}});
    if(req.url==='/api/ai/config'&&req.method==='GET')return json(res,200,{enabled:true,model:'gpt-6-luna',allowedModels:['gpt-6-luna','gpt-6.1-sol'],credentialSource:'encrypted_secret'});
    if(req.url==='/api/ai/config'&&req.method==='PUT')return json(res,200,{enabled:true,model:body.model,allowedModels:['gpt-6-luna','gpt-6.1-sol']});
    if(req.url==='/api/ai/usage')return json(res,200,{requests:1,completed:1,tokens:{input:7,output:4}});
    if(req.url==='/api/ai/test'&&req.method==='POST')return json(res,201,{text:'OK',usage:{totalTokens:12}});
    if(req.url==='/api/ai/responses'&&req.method==='POST')return json(res,201,{text:'Real provider reply',model:'gpt-6-luna',usage:{totalTokens:20}});
    return json(res,404,{message:'not found'});
  });
  const upstreamUrl=await listen(upstream);t.after(()=>close(upstream));
  const listener=createServer();const origin=await listen(listener);t.after(()=>close(listener));
  listener.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:upstreamUrl,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const request=(path,init={})=>fetch(origin+path,{redirect:'manual',...init});
  let res=await request('/console/ai');assert.equal(res.status,200);
  res=await request('/console/api/data/ai/config');assert.equal(res.status,401);
  res=await request('/console/api/session/login',{method:'POST',headers:{origin,'content-type':'application/json'},body:JSON.stringify({email:'a@example.org',password:'correct'})});
  assert.equal(res.status,200);const login=await res.json();const jar=cookies(res);assert(login.csrfToken);
  assert.match(res.headers.getSetCookie().join(''),/HttpOnly/);
  const auth={cookie:jar};
  res=await request('/console/api/data/ai/config',{headers:auth});assert.equal(res.status,200);
  const config=await res.json();assert.equal(config.model,'gpt-6-luna');assert(!JSON.stringify(config).includes('sk-proj-'));
  res=await request('/console/api/data/ai/usage',{headers:auth});assert.equal(res.status,200);assert.equal((await res.json()).tokens.input,7);
  const headers={...auth,origin,'x-csrf-token':login.csrfToken,'content-type':'application/json'};
  res=await request('/console/api/ai/config',{method:'PUT',headers,body:JSON.stringify({model:'gpt-6.1-sol'})});assert.equal(res.status,200);
  res=await request('/console/api/ai/test',{method:'POST',headers,body:'{}'});assert.equal(res.status,201);
  res=await request('/console/api/ai/responses',{method:'POST',headers,body:JSON.stringify({input:'Привет!',maxOutputTokens:512})});assert.equal(res.status,201);assert.equal((await res.json()).text,'Real provider reply');
  const count=upstreamRequests.length;
  res=await request('/console/api/ai/responses',{method:'POST',headers:{...auth,origin,'content-type':'application/json'},body:JSON.stringify({input:'Hello'})});assert.equal(res.status,403);
  res=await request('/console/api/ai/test',{method:'POST',headers:{...headers,origin:'https://evil.example'},body:'{}'});assert.equal(res.status,403);
  res=await request('/console/api/ai/arbitrary',{method:'POST',headers,body:'{}'});assert.equal(res.status,400);
  res=await request('/console/api/ai/responses',{method:'POST',headers,body:JSON.stringify({input:'x'.repeat(8001)})});assert.equal(res.status,400);
  res=await request('/console/api/data/ai/private-key',{headers:auth});assert.equal(res.status,404);
  assert.equal(upstreamRequests.length,count);
  assert(upstreamRequests.some(x=>x.path==='/api/ai/responses'&&x.body.input==='Привет!'));
});
