import test from 'node:test';
import assert from 'node:assert/strict';
import { ProviderSendError, retryPlan, retryAfterMilliseconds } from '../packages/message-core/src/delivery-policy.ts';
import { WebhookHttpError, webhookRetryPlan } from '../packages/core/src/webhook-retry.ts';

test('Telegram refuses ambiguous automatic replays after timeout and 5xx', () => {
  const ambiguous = new ProviderSendError('TELEGRAM_OUTCOME_UNKNOWN', false, false);
  assert.deepEqual(retryPlan('telegram', ambiguous, 1).status, 'dead');
  assert.deepEqual(retryPlan('telegram', new Error('timeout'), 1).status, 'dead');
  assert.deepEqual(retryPlan('telegram', new ProviderSendError('TELEGRAM_HTTP_400', false, true), 1).status, 'dead');
});

test('Telegram only retries confirmed rate-limit rejections, respecting Retry-After', () => {
  const error = new ProviderSendError('TELEGRAM_RATE_LIMIT', true, true, 70_000);
  const plan = retryPlan('telegram', error, 1, 8, 1000);
  assert.equal(plan.status, 'failed');
  assert.equal(plan.availableAt.getTime(), 71_000);
  assert.equal(retryPlan('telegram', error, 8).status, 'dead');
});

test('VK can retry with stable random_id; rejects fatal provider errors', () => {
  assert.equal(retryPlan('vk', new ProviderSendError('TRANSPORT_OUTCOME_UNKNOWN', true, true), 2).status, 'failed');
  assert.equal(retryPlan('vk', new ProviderSendError('VK_REJECTED_5', false, true), 2).status, 'dead');
  assert.equal(retryPlan('vk', new Error('bad account binding'), 2).status, 'dead');
});

test('Retry-After supports delta-seconds and HTTP dates, never unbounded waits', () => {
  assert.equal(retryAfterMilliseconds('5', 0), 5000);
  assert.equal(retryAfterMilliseconds('9999999999', 0), 900000);
  assert.equal(retryAfterMilliseconds('bad', 0), 0);
  assert.equal(retryAfterMilliseconds('Wed, 21 Oct 2015 07:28:00 GMT', Date.parse('Wed, 21 Oct 2015 07:27:00 GMT')), 60_000);
});

test('webhook 4xx closes delivery; 429, 5xx and network failures back off', () => {
  assert.equal(webhookRetryPlan(new WebhookHttpError(400), 1, 8).dead, true);
  assert.equal(webhookRetryPlan(new WebhookHttpError(403), 1, 8).dead, true);
  assert.equal(webhookRetryPlan(new WebhookHttpError(429, 45000), 1, 8, 100).availableAt.getTime(), 45100);
  assert.equal(webhookRetryPlan(new WebhookHttpError(503), 2, 8).dead, false);
  assert.equal(webhookRetryPlan(new Error('timeout'), 2, 8).dead, false);
  assert.equal(webhookRetryPlan(new WebhookHttpError(503), 8, 8).dead, true);
});
