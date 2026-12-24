import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { digest } from './store.mjs';

const root = fileURLToPath(new URL('../proto/', import.meta.url));
const prefix = 'build.bazel.remote.execution.v2';
const definitions = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto',
  'google/bytestream/bytestream.proto'
], { includeDirs:[root], longs:String, defaults:true });
const services = grpc.loadPackageDefinition(definitions);
export const api = services.build.bazel.remote.execution.v2;
export const bytestream = services.google.bytestream;
export const result = definitions[prefix+'.ActionResult'];

// A late action upload may refer to an output already evicted. Verify bytes
// without promoting dependencies or accepting an incomplete directory tree.
export function availableAction(store, bytes) {
  let action;
  try { action=result.deserialize(bytes); }
  catch { return null; }
  if (action.outputDirectories.length) return null;
  const outputs=action.outputFiles.map(file=>file.digest);
  if (action.stdoutDigest) outputs.push(action.stdoutDigest);
  if (action.stderrDigest) outputs.push(action.stderrDigest);
  const verified=new Set();
  for (const d of outputs) {
    if (!d) return null;
    const n=Number(d.sizeBytes);
    if (n===0 && d.hash===digest(Buffer.alloc(0))) continue;
    if (verified.has(d.hash) && store.hasBlob(d.hash,n)) continue;
    if (!store.hasBlob(d.hash,n) || !store.get('cas',d.hash,{promote:false})) return null;
    verified.add(d.hash);
  }
  return action;
}
