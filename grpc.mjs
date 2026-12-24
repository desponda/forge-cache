import grpc from '@grpc/grpc-js';
import loader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { digest } from './store.mjs';

const root = fileURLToPath(new URL('./proto/', import.meta.url));
const prefix = 'build.bazel.remote.execution.v2';
const definitions = loader.loadSync([
  'build/bazel/remote/execution/v2/remote_execution.proto',
  'google/bytestream/bytestream.proto'
], { includeDirs:[root], longs:String, defaults:true });
const services = grpc.loadPackageDefinition(definitions);
export const api = services.build.bazel.remote.execution.v2;
export const bytestream = services.google.bytestream;
const result = definitions[prefix+'.ActionResult'];
const S = grpc.status;
const batchLimit = 3 * 1024 ** 2;
const maxBlob = 128 * 1024 ** 2;
const empty = digest(Buffer.alloc(0));

function check(ok, message, code=S.INVALID_ARGUMENT) {
  if (!ok) throw Object.assign(Error(message),{code});
}
function error(e) {
  if (e.code === 'DIGEST') return {code:S.INVALID_ARGUMENT,message:'Digest mismatch'};
  return Number.isInteger(e.code) ? e : {code:S.INTERNAL,message:'Cache operation failed'};
}
function unary(fn) {
  return ({request:r},done)=>{
    try {
      check(!r.instanceName,'Only the default instance is supported');
      check(!r.digestFunction || r.digestFunction===1,'Expected SHA-256');
      done(null,fn(r));
    } catch(e) { done(error(e)); }
  };
}
function size(d) {
  check(d && /^[a-f0-9]{64}$/.test(d.hash) && /^\d+$/.test(d.sizeBytes),'Invalid digest');
  const n=Number(d.sizeBytes);
  check(Number.isSafeInteger(n),'Invalid length');
  return n;
}
function resource(name,upload) {
  const match=(upload ? /^uploads\/[^/]+\/blobs\/([a-f0-9]{64})\/(\d+)(?:\/.*)?$/ :
    /^blobs\/([a-f0-9]{64})\/(\d+)$/).exec(name);
  check(match,'Unsupported ByteStream resource');
  return {hash:match[1],sizeBytes:match[2]};
}
function batch(items,fn) {
  // A malformed digest belongs to its individual result, not its siblings.
  let total=0;
  for (const item of items) {
    try { total+=size(item.digest??item); }
    catch { continue; }
  }
  check(items.length<=4096 && total<=batchLimit,
    'Batch is too large',S.RESOURCE_EXHAUSTED);
  return {responses:items.map(item=>{
    const digest=item.digest??item;
    try { size(digest); return {digest,status:{code:S.OK},...fn(item)}; }
    catch(e) { const {code,message}=error(e); return {digest,status:{code,message}}; }
  })};
}

export async function startGrpc(store,port=9092) {
  const server=new grpc.Server({'grpc.max_receive_message_length':4*1024**2});
  function present(d) {
    const n=size(d);
    return (n===0 && d.hash===empty) || store.hasBlob(d.hash,n);
  }
  function read(d) {
    check(present(d),'Missing blob',S.NOT_FOUND);
    return d.hash===empty ? Buffer.alloc(0) : store.get('cas',d.hash);
  }
  server.addService(api.Capabilities.service,{
    getCapabilities:unary(()=>({
      lowApiVersion:{major:2},highApiVersion:{major:2,minor:2},
      cacheCapabilities:{digestFunctions:[1],actionCacheUpdateCapabilities:{updateEnabled:true},
        maxBatchTotalSizeBytes:batchLimit}
    }))
  });
  server.addService(api.ActionCache.service,{
    getActionResult:unary(r=>{
      size(r.actionDigest);
      const value=store.get('ac',r.actionDigest.hash);
      check(value,'Unknown action',S.NOT_FOUND);
      const action=result.deserialize(value);
      // Directory closure verification is not implemented. A miss is safe.
      check(!action.outputDirectories.length,'Directory result requires verification',S.NOT_FOUND);
      const outputs=action.outputFiles.map(file=>file.digest);
      if (action.stdoutDigest) outputs.push(action.stdoutDigest);
      if (action.stderrDigest) outputs.push(action.stderrDigest);
      check(outputs.every(d=>d && present(d)),'Incomplete action result',S.NOT_FOUND);
      return action;
    }),
    updateActionResult:unary(r=>{
      size(r.actionDigest);
      check(r.actionResult,'Missing action result');
      store.put('ac',r.actionDigest.hash,result.serialize(r.actionResult));
      return r.actionResult;
    })
  });
  server.addService(api.ContentAddressableStorage.service,{
    findMissingBlobs:unary(r=>({missingBlobDigests:r.blobDigests.filter(d=>!present(d))})),
    batchReadBlobs:unary(r=>batch(r.digests,d=>({data:read(d)}))),
    batchUpdateBlobs:unary(r=>batch(r.requests,item=>{
      check(!item.compressor && item.data.length===size(item.digest),'Invalid blob');
      store.put('cas',item.digest.hash,item.data);
    }))
  });
  let reserved=0;
  server.addService(bytestream.ByteStream.service,{
    queryWriteStatus:unary(r=>{
      const d=resource(r.resourceName,true);
      check(present(d),'No committed upload',S.NOT_FOUND);
      return {complete:true,committedSize:size(d)};
    }),
    read(call) {
      try {
        const {resourceName,readOffset,readLimit}=call.request;
        const data=read(resource(resourceName,false));
        let pos=Number(readOffset);
        check(pos>=0 && pos<=data.length,'Offset outside blob',S.OUT_OF_RANGE);
        check(Number(readLimit)>=0,'Invalid limit');
        const end=Math.min(data.length,pos+(Number(readLimit)||data.length));
        function pump() {
          while (pos<end && !call.cancelled) {
            const start=pos;
            pos=Math.min(end,pos+65536);
            if (!call.write({data:data.subarray(start,pos)})) return call.once('drain',pump);
          }
          call.end();
        }
        pump();
      } catch(e) { call.emit('error',error(e)); }
    },
    async write(call,done) {
      let allocated=0;
      try {
        let name,d,buf,offset=0,finished=false;
        for await (const r of call) {
          if (!buf) {
            name=r.resourceName;
            d=resource(name,true);
            const n=size(d);
            check(n<=maxBlob && reserved+n<=2*maxBlob,'Upload budget exceeded',S.RESOURCE_EXHAUSTED);
            allocated=n;
            reserved+=n;
            buf=Buffer.alloc(n);
          }
          check(!finished && (!r.resourceName || r.resourceName===name),'Invalid upload sequence');
          check(Number(r.writeOffset)===offset && offset+r.data.length<=buf.length,'Invalid offset',S.OUT_OF_RANGE);
          offset+=r.data.copy(buf,offset);
          finished=r.finishWrite;
        }
        check(finished && offset===buf.length,'Incomplete upload');
        store.put('cas',d.hash,buf);
        done(null,{committedSize:offset});
      } catch(e) { done(error(e)); }
      finally { reserved-=allocated; }
    }
  });
  const bound=await new Promise((resolve,reject)=>server.bindAsync('127.0.0.1:'+port,
    grpc.ServerCredentials.createInsecure(),(e,p)=>e?reject(e):resolve(p)));
  return {server,port:bound};
}
