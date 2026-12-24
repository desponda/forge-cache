# Native service configuration

This reference covers environment variables read by the native Rust service and its maintenance commands in this tree. A missing value uses the default shown. Numeric values are unsigned decimal integers; malformed values fail startup or command execution. The service binds its gRPC and inventory listeners to loopback.

## Storage owner and router action store

The owner opens its local CAS store. A cluster router opens a local action store and uses the same three quotas. Offline owner maintenance and cluster maintenance use these quotas when opening stores. A frontend has no local store and rejects the three quota variables if set.

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_MAX_BYTES` | 1 GiB (`1073741824`) | Unsigned byte count | Owner store or router action store. Includes segment length and live action bytes. Frontend rejects it. |
| `FORGE_MAX_OBJECTS` | `65536` | Unsigned count | Owner store or router action store. Frontend rejects it. |
| `FORGE_MAX_PARTS` | `262144` | Unsigned count | Owner store or router action store. Frontend rejects it. Keep at or below `262144` when using bounded offline reclaim. Frontend rejects it. |

Keep the configured quotas at their original values when reopening an existing store. Lowering them below charged usage can prevent it from opening.

## Owner-only settings

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_INVENTORY_PORT` | Unset (dashboard disabled) | Port `0`–`65535`; `0` asks the OS for a port | Standard owner only. The dashboard binds to loopback. Frontend and cluster router reject the variable if present. |
| `FORGE_TRACK_OWNERS` | `0` | `0` or `1` | Standard owner only. `1` requires `FORGE_INVENTORY_PORT` and enables the full startup ownership audit. Frontend and cluster router reject it if present. |
| `FORGE_RETENTION` | Unset (`off`) | `off`, `fifo`, `second-chance` | Standard owner only. FIFO or second chance enables startup ownership validation and bounded automatic CAS eviction. Frontend and cluster router reject it if present, including `off`. |
| `FORGE_PREFILL_SOURCE` | `0` | `0` or `1` | Standard owner only. Set `1` on source owners for the live `prefill` command. It is invalid with retention enabled. Frontend and cluster router reject it if present. |

Setting only `FORGE_INVENTORY_PORT` enables basic occupancy inventory. `FORGE_TRACK_OWNERS=1` adds audited ownership data and action dependency inspection. The dashboard is intended for trusted local access.

## Frontend settings

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_FRONTEND_RAM_BYTES` | `0` (disabled) | `0`–`268435456` bytes | Frontend only; ignored by owner and router. Bounds the optional volatile read cache. It does not change owner storage quotas or durability. |
| `FORGE_FRONTEND_RAM_ADMISSION` | `first-hit` | `first-hit`, `second-hit` | Frontend only; ignored by owner and router. Selects admission for the optional RAM cache. The value is validated even when the byte budget is zero. |
| `FORGE_SHARE_READS` | `0` | `0` or `1` | Frontend only. Enables sharing concurrent singleton batch reads before owner dispatch. The cluster router rejects it if present; a storage owner does not use it. |

The frontend also rejects `FORGE_INVENTORY_PORT`, `FORGE_PREFILL_SOURCE`, `FORGE_TRACK_OWNERS`, `FORGE_RETENTION`, `FORGE_MAX_BYTES`, `FORGE_MAX_PARTS` and `FORGE_MAX_OBJECTS` whenever they are present. Keep storage and frontend settings in separate process environments.

## Cluster router and maintenance command

| Variable | Default | Accepted values | Scope and restrictions |
| --- | --- | --- | --- |
| `FORGE_MIRROR_ACKS` | `3` | `2` or `3` | Cluster router only; ignored by owner and frontend. `2` allows one owner per shard to be unavailable for a write and records a durable repair obligation. Other values fail startup. |
| `FORGE_PREFILL_MIB_PER_SECOND` | `64` | `1`–`4096` MiB/s | `prefill` command only; controls paced transfer. It is not read by a running owner, frontend or router. |

The cluster router rejects `FORGE_RETENTION`, `FORGE_TRACK_OWNERS`, `FORGE_SHARE_READS`, `FORGE_INVENTORY_PORT` and `FORGE_PREFILL_SOURCE` whenever present. It accepts the `FORGE_MAX_*` values for its local action store and `FORGE_MIRROR_ACKS` for mirror writes.

## Check the reference against native code

Run the dependency-free regression checker from the repository root:

```sh
node scripts/check-native-config.mjs
```

It discovers `FORGE_` names in production Rust source, requires each supported setting in this reference, and rejects stale reference entries. Test hooks (`FORGE_TEST_*`) and Rust example or benchmark directories are excluded. The checker includes synthetic cases for a new undocumented setting, test hooks and benchmark-only source paths.

## Machine-readable inventory

The JSON list below is the checker’s inventory. Keep each entry’s role, default and restrictions aligned with the operator tables above.

```json native-config-inventory
{
  "variables": [
    { "name": "FORGE_MAX_BYTES", "role": "owner and cluster router local stores", "default": "1073741824 bytes", "restrictions": "frontend rejects it" },
    { "name": "FORGE_MAX_OBJECTS", "role": "owner and cluster router local stores", "default": "65536", "restrictions": "frontend rejects it" },
    { "name": "FORGE_MAX_PARTS", "role": "owner and cluster router local stores", "default": "262144", "restrictions": "frontend rejects it; reclaim requires at most 262144" },
    { "name": "FORGE_INVENTORY_PORT", "role": "storage owner", "default": "unset", "restrictions": "frontend and cluster router reject it" },
    { "name": "FORGE_TRACK_OWNERS", "role": "storage owner", "default": "0", "restrictions": "1 requires FORGE_INVENTORY_PORT; frontend and cluster router reject it" },
    { "name": "FORGE_RETENTION", "role": "storage owner", "default": "unset (off)", "restrictions": "frontend and cluster router reject it; prefill source must be disabled" },
    { "name": "FORGE_PREFILL_SOURCE", "role": "standard storage owner", "default": "0", "restrictions": "1 is incompatible with retention; frontend and cluster router reject it" },
    { "name": "FORGE_FRONTEND_RAM_BYTES", "role": "frontend", "default": "0", "restrictions": "maximum 268435456 bytes" },
    { "name": "FORGE_FRONTEND_RAM_ADMISSION", "role": "frontend", "default": "first-hit", "restrictions": "first-hit or second-hit; validated while RAM is disabled" },
    { "name": "FORGE_SHARE_READS", "role": "frontend", "default": "0", "restrictions": "0 or 1; cluster router rejects it" },
    { "name": "FORGE_MIRROR_ACKS", "role": "cluster router", "default": "3", "restrictions": "2 or 3" },
    { "name": "FORGE_PREFILL_MIB_PER_SECOND", "role": "prefill command", "default": "64", "restrictions": "1 through 4096 MiB/s" }
  ]
}
```
