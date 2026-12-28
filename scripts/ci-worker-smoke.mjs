// Verify the runtime can boot and serve a request before the full Worker suite.
// This exercises only local Miniflare bindings, without an instance or network fallback.
import { Miniflare, convertV4MiniflareOptions } from 'miniflare';
import assert from 'node:assert/strict';

const mf = new Miniflare(convertV4MiniflareOptions({
  modules: true,
  script: 'export default { async fetch(request, env) { return Response.json(await env.DB.prepare("SELECT 42 AS n").first()) } }',
  compatibilityDate: '2026-10-11',
  cf: false,
  d1Databases: ['DB'],
}));
try {
  console.log('Starting isolated Worker');
  await mf.ready;
  console.log('Worker ready');
  const response = await mf.dispatchFetch('http://localhost/');
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { n: 42 });
  console.log('Worker and local D1 responded');
} finally {
  await mf.dispose();
}
