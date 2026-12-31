import { connect } from './connection.mjs'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createInterface } from 'node:readline'
import { setTimeout as wait } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'
import assert from 'node:assert/strict'
import grpc from '@grpc/grpc-js'

const root = fileURLToPath(new URL('../../',import.meta.url))
const fixture = spawn('java', ['-cp','target/universal/stage/lib/*','integration/Fixture.java'],
  { cwd:root, stdio:['pipe','pipe','inherit'] })
const lines = createInterface({input:fixture.stdout})
const clients = [8080,8081].map(p => connect('127.0.0.1:'+p,false))
const streams = []
const topic = 'amr.test-'+Date.now()
let generation
const deadline = setTimeout(() => { fixture.kill(); console.error('Integration timeout'); process.exit(1) },90000)
async function command(op,n='') {
  fixture.stdin.write(op+' '+topic+' '+n+'\n')
  assert.equal((await once(lines,'line'))[0],'ok')
}
function subscribe(client,checkpoints=[]) {
  const call = client.subscribe()
  streams.push(call)
  call.write({topic,checkpoints})
  const events = call[Symbol.asyncIterator]()
  return async () => {
    const event = (await events.next()).value
    assert.equal(event?.topic,topic)
    return event
  }
}
try {
  const [a,b] = clients.map(c=>subscribe(c))
  for (const next of [a,b]) assert.equal((await next()).status,'PENDING')
  await command('create')
  await command('send',4)
  for (const next of [a,b]) {
    assert.equal((await next()).status,'LIVE')
    const seen = [[],[]]
    for (let i=0;i<4;i++) {
      const {record:r} = await next()
      seen[r.partition].push(r.offset)
      assert.ok(r.topicGeneration)
      generation = r.topicGeneration
    }
    assert.deepEqual(seen,[['0','1'],['0','1']])
  }
  console.log('Pending topic and two independent gateways passed')
  streams[0].cancel()
  await command('send',10)
  const read = subscribe(clients[1],[0,1].map(partition=>({
    partition,lastApplied:'1',topicGeneration:generation
  })))
  assert.equal((await read()).status,'REPLAY')
  const history = [[],[]]
  for(let i=0;i<10;i++) {
    const event = await read()
    assert.equal(event.status,'HISTORY')
    history[event.record.partition].push(event.record.offset)
  }
  for(const offsets of history) assert.deepEqual(offsets,['2','3','4','5','6'])
  assert.equal((await read()).status,'LIVE')
  await command('send',2)
  for(let i=0;i<2;i++) assert.equal((await read()).record.offset,'7')
  streams[2].write({topic,remove:true})
  assert.equal((await read()).status,'REMOVED')
  console.log('Cross-instance replay, live cutover and unsubscribe passed')
  const list = await new Promise((resolve,reject)=>clients[0].listTopics({},(e,r)=>e?reject(e):resolve(r)))
  assert.ok(list.topics.includes(topic))
  const legacy = clients[1].subscribeToTopic({topic})
  streams.push(legacy)
  const data = once(legacy,'data')
  await wait(500)
  await command('send',2)
  assert.equal((await data)[0].topic,topic)
  console.log('Legacy APIs passed')
  const invalid = subscribe(clients[0],[{partition:0,lastApplied:'9999999',topicGeneration:generation}])
  assert.equal((await invalid()).status,'REPLAY')
  await assert.rejects(invalid(),e=>e.code===grpc.status.OUT_OF_RANGE)
  const reset = subscribe(clients[1])
  assert.equal((await reset()).status,'LIVE')
  await command('delete')
  assert.equal((await reset()).status,'RESET')
  await wait(750)
  await command('create')
  await command('send',2)
  assert.equal((await reset()).status,'LIVE')
  const fresh = (await reset()).record
  assert.notEqual(fresh.topicGeneration,generation)
  assert.equal(fresh.offset,'0')
  console.log('Out-of-range checkpoint and topic recreation passed')
  await command('delete')
} finally {
  for(const stream of streams) { stream.on('error', e=>{if(e.code!==1)console.error(e)}); stream.cancel() }
  for(const client of clients) client.close()
  fixture.stdin.end()
  clearTimeout(deadline)
}

