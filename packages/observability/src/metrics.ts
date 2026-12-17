import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';

// One registry per process. Recreating it for each scrape leaks default metric
// collectors and prevents counters from accumulating across requests.
const registry = new Registry();
registry.setDefaultLabels({ service: 'api' });
collectDefaultMetrics({ register: registry, prefix: 'cajeer_' });

const requests = new Counter({
  name: 'cajeer_http_requests_total',
  help: 'Completed API requests.',
  labelNames: ['method', 'route', 'status_class'],
  registers: [registry],
});
const latency = new Histogram({
  name: 'cajeer_http_request_duration_seconds',
  help: 'API request duration in seconds.',
  labelNames: ['method', 'route'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
  registers: [registry],
});
const ready = new Gauge({
  name: 'cajeer_api_ready',
  help: 'API readiness: 1 when serving, 0 while stopping.',
  registers: [registry],
});
ready.set(0);

export function setApiReady(value: boolean): void { ready.set(value ? 1 : 0); }

export function recordHttpRequest(method: string, route: string | undefined, status: number, durationMs: number): void {
  // Only Fastify route templates are retained, never concrete user IDs or query strings.
  const safeRoute = route && route.length <= 120 && /^\/[a-zA-Z0-9_/:.*-]+$/.test(route) ? route : 'unmatched';
  if (safeRoute === '/api/system/metrics') return; // Avoid measuring the scrape itself.
  const safeMethod = /^(GET|HEAD|POST|PUT|PATCH|DELETE|OPTIONS)$/.test(method) ? method : 'OTHER';
  const statusClass = status >= 100 && status <= 599 ? `${Math.floor(status / 100)}xx` : 'unknown';
  requests.inc({ method: safeMethod, route: safeRoute, status_class: statusClass });
  if (Number.isFinite(durationMs) && durationMs >= 0) latency.observe({ method: safeMethod, route: safeRoute }, durationMs / 1000);
}

export function createMetricsRegistry(): Registry { return registry; }
