import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createOpenAiResponse, OpenAiTransportError } from '../apps/api/src/modules/ai/openai-transport.ts';

const KEY = 'sk-proj-0123456789abcdefghijk';
function response(status, data, headers = {}) {
  return new Response(JSON.stringify(data), { status, headers: { 'content-type': 'application/json', ...headers } });
}
const success = {
  id: 'resp_123', model: 'gpt-6-luna', status: 'completed',
  output: [{ type: 'message', content: [{ type: 'output_text', text: 'Работает.' }] }],
  usage: { input_tokens: 13, output_tokens: 8, total_tokens: 21, input_tokens_details: { cached_tokens: 5 } },
};
const request = { apiKey: KEY, model: 'gpt-6-luna', input: 'Проверка', maxOutputTokens: 256 };

test('Responses API: real HTTP request shape, authorization, privacy, usage and output', async () => {
  let captured;
  const fetchFn = async (url, opts) => {
    captured = { url, opts }; return response(200, success, { 'x-request-id': 'req_1' });
  };
  const result = await createOpenAiResponse(request, fetchFn);
  assert.equal(captured.url, 'https://api.openai.com/v1/responses');
  assert.equal(captured.opts.method, 'POST');
  assert.equal(captured.opts.redirect, 'manual');
  assert.equal(captured.opts.headers.authorization, `Bearer ${KEY}`);
  const payload = JSON.parse(captured.opts.body);
  assert.equal(payload.store, false); assert.deepEqual(payload.tools, []);
  assert.equal(payload.max_output_tokens, 256); assert.equal(payload.input, 'Проверка');
  assert.equal(payload.model, request.model);
  assert.equal(result.text, 'Работает.'); assert.equal(result.requestId, 'req_1');
  assert.deepEqual(result.usage, { inputTokens: 13, outputTokens: 8, cachedInputTokens: 5, totalTokens: 21 });
  assert(!JSON.stringify(result).includes(KEY));
});

test('Responses API: invalid credentials, permanent errors, 429 and 5xx are sanitized and never replayed', async () => {
  for (const [status, kind] of [[401,'auth'],[403,'auth'],[429,'rate_limit'],[500,'unavailable'],[400,'invalid_response'],[302,'invalid_response']]) {
    let calls = 0;
    await assert.rejects(() => createOpenAiResponse(request, async () => {calls++;return response(status,{error:{message:`secret ${KEY}`}},{'retry-after':'3'});}), error => {
      assert(error instanceof OpenAiTransportError);assert.equal(error.kind,kind); assert(!error.message.includes(KEY));
      if(status===429) assert.equal(error.retryAfterSeconds,3);return true;
    });
    assert.equal(calls,1,`${status} must not retry a billable POST`);
  }
});

test('Responses API: rejects malformed success, incomplete response, no output, and oversized payload', async () => {
  for (const invalid of [{...success,status:'incomplete'}, {...success,output:[]}, {...success,usage:null}]) {
    await assert.rejects(() => createOpenAiResponse(request,async()=>response(200,invalid)), e=>e.kind==='invalid_response');
  }
  await assert.rejects(() => createOpenAiResponse(request,async()=>new Response('{bad',{status:200})), e=>e.kind==='invalid_response');
  await assert.rejects(() => createOpenAiResponse(request,async()=>response(200,{...success,output:success.output,unused:'x'.repeat(1_100_000)})),e=>e.kind==='invalid_response');
});

test('Responses API: validates credentials and input before any outgoing network request', async () => {
  let called=false; const never = async()=>{called=true;return response(200,success);};
  for (const bad of [{...request,apiKey:'unsafe'}, {...request,input:' '}, {...request,maxOutputTokens:2500}, {...request,input:'x'.repeat(33000)}, {...request,model:'other/model'}]) {
    await assert.rejects(()=>createOpenAiResponse(bad,never),OpenAiTransportError);
  }
  assert.equal(called,false);
});

test('Responses API: unknown network failure is sanitized', async () => {
  await assert.rejects(() => createOpenAiResponse(request,async()=>{throw new Error(`Sensitive ${KEY}`);}),err=>err.kind==='network'&&!err.message.includes(KEY));
});

test('AI server integration: RBAC, encrypted secret resolver, audit-free prompt storage and schema', () => {
  const root = new URL('../',import.meta.url);
  const read = path=>readFileSync(new URL(path,root),'utf8');
  const controller=read('apps/api/src/modules/ai/ai.controller.ts');
  const svc=read('apps/api/src/modules/ai/ai.service.ts');
  const schema=read('prisma/schema.prisma');
  assert.match(controller,/permissions\.aiUse/);assert.match(controller,/permissions\.aiManage/);
  assert.match(svc,/resolveIntegrationSecret\(KEY_NAME\)/);
  assert.match(svc,/aiRequest\.create/);assert.match(svc,/aiConfiguration\.upsert/);
  assert.match(schema,/model AiRequest/);assert.match(schema,/model AiConfiguration/);
  assert(!/\bprompt\s+String/.test(schema.slice(schema.indexOf('model AiRequest'),schema.indexOf('model Secret'))));
});
