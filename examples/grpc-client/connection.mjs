import grpc from '@grpc/grpc-js'
import loader from '@grpc/proto-loader'
import { fileURLToPath } from 'node:url'

const proto = fileURLToPath(new URL('../../src/main/protobuf/stream_router.proto', import.meta.url))
const definition = loader.loadSync(proto, { longs: String, defaults: true })
const { StreamRouter } = grpc.loadPackageDefinition(definition).com.example.grpc

export function connect(address, tls = true) {
  return new StreamRouter(address, tls ? grpc.credentials.createSsl() : grpc.credentials.createInsecure())
}

