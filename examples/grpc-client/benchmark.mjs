// Run against the isolated local test broker using BENCHMARK=1 bash integration/run.sh.
import { connect } from './connection.mjs'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import assert from 'node:assert/strict'

const fixture = spawn('java',['-cp','target/universal/stage/lib/*','integration/Fixture.java'],
  {cwd:fileURLToPath(new URL('../../',import.meta.url)),stdio:['pipe','pipe','inherit']})
const lines = createInterface({input:fixture.stdout})
const topic = 'amr.test-load-'+Date.now()
const sent = 3000
async function command(op,n=0) {
  fixture.stdin.write(op+' '+topic+' '+n+'\n')
  await once(lines,'line')
}
const client = connect('127.0.0.1:8080',false)
const call = client.subscribe()
const events = call[Symbol.asyncIterator]()
const ages = []
const last = [-1,-1]
const timeout = setTimeout(()=>{fixture.kill();process.exit(1)},30000)
try {
  call.write({topic})
  assert.equal((await events.next()).value.status,'PENDING')
  await command('create')
  assert.equal((await events.next()).value.status,'LIVE')
  const start = performance.now()
  const sending = command('bench',sent)
  while (ages.length < sent) {
    const event = await Promise.race([events.next(),sleep(2000,undefined,{ref:false})])
    if(!event) break
    const r = event.value.record
    const [time,seq] = r.payload.toString().split(' ').map(Number)
    ages.push(Date.now()-time)
    assert.ok(seq > last[r.partition], 'Order regression')
    last[r.partition] = seq
  }
  await sending
  assert.ok(ages.length)
  ages.sort((a,b)=>a-b)
  const p = q=>ages[Math.ceil(q*ages.length)-1]
  console.log({sent,received:ages.length,p50ms:p(.50),p95ms:p(.95),p99ms:p(.99),
    elapsedMs:Math.round(performance.now()-start)})
  await command('delete')
} finally {
  clearTimeout(timeout)
  call.cancel()
  client.close()
  fixture.stdin.end()
}

