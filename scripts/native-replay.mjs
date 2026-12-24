// Trusted Linux fixture: node scripts/native-replay.mjs path/to/forge-cas
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';

assert.equal(process.platform, 'linux');
assert.equal(process.argv.length, 3, 'Usage: node scripts/native-replay.mjs path/to/forge-cas');
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'forge-native-'));
const cache = join(root, 'cache');
const run = (command,args) => execFileSync(command,args,{
  cwd:root, encoding:'utf8', timeout:15000, killSignal:'SIGKILL'
});
const sha = data => createHash('sha256').update(data).digest('hex');

async function withServer(test) {
  const child = spawn(binary,[cache,'0'],{cwd:root,stdio:['ignore','pipe','inherit']});
  const lines = createInterface({input:child.stdout});
  const closed = new Promise(resolve => child.once('close',resolve));
  try {
    const signal = AbortSignal.timeout(10000);
    const [address] = await Promise.race([
      once(lines,'line',{signal}),
      once(child,'exit',{signal}).then(() => { throw Error('server exited before listening'); })
    ]);
    assert.match(address,/^127\.0\.0\.1:[1-9]\d{0,4}$/);
    assert.ok(Number(address.split(':')[1]) <= 65535);
    await test(async (hash,body,timeout=10000) => {
      const response = await fetch('http://'+address+'/cas/'+hash,{
        method:body === undefined ? 'GET' : 'PUT', body,
        redirect:'error', signal:AbortSignal.timeout(timeout)
      });
      return {status:response.status, data:Buffer.from(await response.arrayBuffer())};
    },address);
  } finally {
    lines.close();
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'),2000);
    try { await closed; } finally { clearTimeout(timer); }
  }
}

async function checkConcurrentRequests(request,address,hot) {
  const stalled = connect(Number(address.split(':')[1]),'127.0.0.1');
  let failure;
  stalled.on('error',error => { failure = error; });
  try {
    const signal = AbortSignal.timeout(8000);
    await once(stalled,'connect',{signal});
    const partial = Buffer.from('abc');
    stalled.write('PUT /cas/'+sha(partial)+' HTTP/1.1\r\nHost: '+address+'\r\nContent-Length: 3\r\n\r\na');
    const cold = Buffer.alloc(524288,7);
    const [hit,put] = await Promise.all([
      request(sha(hot),undefined,3000),request(sha(cold),cold,3000)
    ]);
    assert.equal(hit.status,200);
    assert.deepEqual(hit.data,hot);
    assert.equal(put.status,200);
    assert.deepEqual((await request(sha(cold),undefined,3000)).data,cold);
    assert.ifError(failure);
    let reply = '';
    stalled.setEncoding('ascii');
    stalled.on('data',part => { reply += part; });
    const ended = once(stalled,'end',{signal});
    stalled.write('bc');
    await ended;
    assert.match(reply,/^HTTP\/1\.1 200 /);
    assert.deepEqual((await request(sha(partial))).data,partial);
  } finally {
    stalled.destroy();
  }
}

try {
  mkdirSync(cache);
  writeFileSync(join(root,'answer.c'),'int answer(void) { return 42; }\n');
  writeFileSync(join(root,'main.c'),
    '#include <stdio.h>\nint answer(void);\nint main(void) { printf("%d\\n", answer()); return 0; }\n');
  const compiler = run('cc',['--version']).split('\n')[0];
  run('cc',['-O2','-c','answer.c','-o','answer.o']);
  const object = readFileSync(join(root,'answer.o'));
  const hash = sha(object);
  const missing = sha('absent');
  rmSync(join(root,'answer.o'));
  await withServer(async (request,address) => {
    assert.equal((await request(missing)).status,404);
    for (let i=0; i<2; i++) {
      const {status} = await request(hash,object);
      assert.ok([200,204].includes(status),'PUT returned '+status);
    }
    await checkConcurrentRequests(request,address,object);
    const bad = await request(missing,object);
    assert.ok([400,422].includes(bad.status),'digest mismatch returned '+bad.status);
    assert.equal((await request(missing)).status,404);
  });
  const tail = Buffer.from('unpublished');
  appendFileSync(join(cache,'payload.seg'),tail);
  assert.equal(run(binary,[cache,'reclaim-tail']).trim(),'reclaimed_bytes='+tail.length);
  assert.equal(run(binary,[cache,'reclaim-tail']).trim(),'reclaimed_bytes=0');
  await withServer(async request => {
    assert.equal((await request(missing)).status,404);
    const {status,data} = await request(hash);
    assert.equal(status,200);
    assert.equal(sha(data),hash);
    assert.deepEqual(data,object);
    writeFileSync(join(root,'restored.o'),data);
  });
  // The stalled upload finishes last, so its three bytes are at the tail.
  const last = sha('abc');
  assert.equal(run(binary,[cache,'evict',last]).trim(),'evicted=true');
  assert.equal(run(binary,[cache,'evict',last]).trim(),'evicted=false');
  assert.equal(run(binary,[cache,'reclaim-tail']).trim(),'reclaimed_bytes=3');
  await withServer(async request => {
    assert.equal((await request(last)).status,404);
    assert.deepEqual((await request(hash)).data,object);
  });
  run('cc',['main.c','restored.o','-o','check']);
  assert.equal(run('./check',[]),'42\n');
  console.log(JSON.stringify({compiler,hash,bytes:object.length,duplicate:true,
    mismatchRejected:true,missing:true,restarted:true,reclaimedBytes:tail.length,linkedOutput:42}));
} finally {
  rmSync(root,{recursive:true,force:true});
}
