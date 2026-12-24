// bb-storage 0a23ec3805c33cf0b3f99d452199a1fb40c14e7d, adapted from README.md.
// Ephemeral, file-backed storage. Start from an empty directory.
// Shared local machines can access this loopback-only unauthenticated test.
local MiB = 1024 * 1024;
local casBlock = 128 * 1024;
local disk(name, block) = {
  'local': {
    keyLocationMap: {
      onBlockDevice: { file: { path: name + '/map', sizeBytes: MiB } },
      maximumGetAttempts: 16, maximumPutAttempts: 64,
    },
    oldBlocks: 2, currentBlocks: 5, newBlocks: 1,
    blocksOnBlockDevice: {
      source: { file: { path: name + '/blocks', sizeBytes: 10 * block } },
      spareBlocks: 2,
    },
  },
};
local allow = { allow: {} };
{
  global: { diagnosticsHttpServer: {
    httpServers: [{ listenAddresses: ['127.0.0.1:9980'], authenticationPolicy: allow }],
    enablePrometheus: true,
  } },
  grpcServers: [{ listenAddresses: ['127.0.0.1:8980'], authenticationPolicy: allow }],
  maximumMessageSizeBytes: 16 * MiB,
  contentAddressableStorageServer: {
    contentAddressableStorage: {
      chunkStorage: disk('cas', casBlock) + {
        'local'+: { chunkingParameters: { minChunkSizeBytes: 32768, horizonSizeBytes: 65536 } },
      },
      chunkMappingStorage: { chunkMappingValidating: { backend: disk('cms', MiB) } },
    },
    getAuthorizer: allow, putAuthorizer: allow, findMissingAuthorizer: allow,
    maximumChunkCount: 100000,
  },
  actionCache: {
    backend: { completenessChecking: {
      backend: disk('ac', MiB), maximumTotalTreeSizeBytes: 16 * MiB,
    } },
    getAuthorizer: allow, putAuthorizer: allow,
  },
}
