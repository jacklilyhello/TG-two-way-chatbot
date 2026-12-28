import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {runInNewContext} from 'node:vm';

const ci=await readFile(new URL('../.github/workflows/ci.yml',import.meta.url),'utf8');
const expression=ci.match(/runs-on: >-\s+\$\{\{([\s\S]*?)\}\}/)?.[1];
const owner='jacklilyhello', repository=owner+'/TG-two-way-chatbot';
const dedicated=['self-hosted','linux','x64','tg-two-way-chatbot'];
const hosted=['ubuntu-latest'];
const push={repository,repository_owner:owner,actor:owner,triggering_actor:owner,event_name:'push',ref:'refs/heads/main'};
const pr={...push,event_name:'pull_request',ref:'refs/pull/1/merge',head_ref:'codex/example',base_ref:'main',
  event:{pull_request:{head:{repo:{full_name:repository}},user:{login:owner}}}};

function route(github) {
  assert.ok(expression);
  return runInNewContext(expression,{github,fromJSON:JSON.parse,startsWith:(s,prefix)=>s.startsWith(prefix)},{timeout:500});
}

test('dedicated CI is restricted to trusted repository pushes and owner PRs',()=>{
  assert.deepEqual(route(push),dedicated);
  assert.deepEqual(route({...push,ref:'refs/heads/codex/feature'}),dedicated);
  assert.deepEqual(route(pr),dedicated);
  for(const event of [
    {...push,repository:'external/TG-two-way-chatbot'}, {...push,actor:'external'},
    {...push,triggering_actor:'other'}, {...push,ref:'refs/tags/main'}, {...pr,event_name:'pull_request_target'},
    {...pr,actor:'external'}, {...pr,base_ref:'other'}, {...pr,head_ref:'feature'},
    {...pr,event:{pull_request:{...pr.event.pull_request,user:{login:'external'}}}},
    // An owner re-run and a trusted-looking source branch cannot promote a fork.
    {...pr,event:{pull_request:{...pr.event.pull_request,head:{repo:{full_name:'fork/TG-two-way-chatbot'}}}}}
  ])assert.deepEqual(route(event),hosted);
});

test('build verification cannot deploy or consume instance credentials',()=>{
  assert.match(ci,/permissions:\n  contents: read\nconcurrency:/);
  assert.doesNotMatch(ci,/pull_request_target:|workflow_run:|secrets\.|^\s*environment:|^\s*sudo |docker (run|exec)|deploy-instance/m);
  assert.match(ci,/persist-credentials: false/);
  assert.match(ci,/npm ci\s+npm ls --depth=0/);
  assert.match(ci,/npm run build\s+test -s dist\/index.js\s+node --input-type=module --check < dist\/index.js/);
  assert.match(ci,/path: dist\/index.js\s+if-no-files-found: error/);
});

test('the workerd compatibility loader is verified, job-local and non-privileged',async()=>{
  const script=await readFile(new URL('./ci-workerd.sh',import.meta.url),'utf8');
  assert.match(ci,/if: runner.environment == 'self-hosted'\s+shell: bash\s+run: bash scripts\/ci-workerd.sh/);
  assert.match(script,/mktemp -d "\$RUNNER_TEMP\//);
  assert.match(script,/[0-9a-f]{64}  libc6.deb' \| sha256sum --check\s+dpkg-deb -x libc6.deb \./);
  assert.match(script,/MINIFLARE_WORKERD_PATH=/);
  assert.doesNotMatch(script,/LD_LIBRARY_PATH=|LD_PRELOAD=|\bsudo\b|\bdocker\b|\bapt(-get)?\b|dpkg -i/);
});

test('the isolated SQLite directory covers both Worker suites and is removed on exit',()=>{
  assert.match(ci,/test_tmp=\$\(mktemp -d \/dev\/shm\/chatbot-vitest\.X+\)\s+trap 'rm -rf -- "\$test_tmp"' EXIT\s+export TMPDIR="\$test_tmp"/);
  assert.match(ci,/node scripts\/ci-worker-smoke.mjs\s+npm test\s+npx vitest run --config scripts\/reliability-drill\/vitest.config.ts/);
});
