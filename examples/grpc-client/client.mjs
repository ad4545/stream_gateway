import { readFileSync, writeFileSync, renameSync } from 'node:fs'
import { setTimeout as sleep } from 'node:timers/promises'
import { connect } from './connection.mjs'
import grpc from '@grpc/grpc-js'

const topics = [...new Set(process.argv.slice(2))]
if (!topics.length) throw Error('Provide one or more topic names')
const path = process.env.CHECKPOINT_FILE || 'client.checkpoint'
let saved = {}
try { saved = JSON.parse(readFileSync(path, 'utf8')) }
catch (error) { if (error.code !== 'ENOENT') throw error }
function persist() {
  writeFileSync(path + '.tmp', JSON.stringify(saved), { mode: 0o600 })
  renameSync(path + '.tmp', path)
}
const client = connect(process.env.GATEWAY || 'localhost:8080', process.env.PLAINTEXT !== '1')
let delay = 1000
for (;;) {
  const stream = client.subscribe()
  for (const topic of topics) stream.write({ topic, checkpoints: Object.values(saved[topic] || {}) })
  try {
    for await (const { status, topic, record } of stream) {
      delay = 1000
      if (!record) {
        console.error(topic, status)
        if (status === 'RESET' || status === 'GENERATION_CHANGED') {
          delete saved[topic]
          persist()
        }
        continue
      }
      const { partition, offset, topicGeneration, key, payload } = record
      const positions = saved[topic] ??= {}
      const previous = positions[partition]
      if (previous?.topicGeneration === topicGeneration && BigInt(previous.lastApplied) >= BigInt(offset)) continue
      // Replace this output with the application's awaited, idempotent state update.
      console.log(JSON.stringify({ topic, partition, offset, key, payload: payload.toString('base64') }))
      positions[partition] = { partition, lastApplied: offset, topicGeneration }
      persist()
    }
  } catch (error) {
    if (![grpc.status.UNAVAILABLE, grpc.status.RESOURCE_EXHAUSTED, grpc.status.CANCELLED,
      grpc.status.INTERNAL, grpc.status.DEADLINE_EXCEEDED, grpc.status.UNKNOWN].includes(error.code)) throw error
    console.error(error.message)
  } finally { stream.cancel() }
  await sleep(delay + Math.random() * 250)
  delay = Math.min(30000, delay * 2)
}

