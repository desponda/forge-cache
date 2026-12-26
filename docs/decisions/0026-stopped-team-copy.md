# 0026. Keep the entire stopped team as one recovery point

An action can refer to chunks on several disks. The catalog also pins
owner identities and records the repairs still owed after an acknowledged
write. Restoring one voter tree or replacing the owner files independently
can combine incompatible points in that history.

## Decision

For the first installed Linux profile, quiesce every writer and stop all
roles. Use the [offline copy command](../TEAM_RESTORE.md) to preserve the
whole state directory. Every current kit role holds a shared marker lock.
The copy requires exclusive locks on the root and marker. Both paths
refuse contention. Direct service invocations and older helpers do not
participate, so the operator must also exclude those processes.

The identifier covers sorted relative names, types, modes, lengths and
bytes, including empty directories. Keep it outside the archive with
the chosen cut and matching software. Stage a new directory on the
destination filesystem, preserve sparse zero blocks, sync the contents,
verify them independently and publish without replacement. Sync the
parent before reporting success. A crash can leave a private stage or
a complete directory without a receipt. Neither is a trusted cut
without a matching external identifier.

## Tradeoffs

The acceptance fixtures use three and six owners, refusal under an active
lock, a file-size limit during copy, and a retry. Copying needs a planned
stop, spare space and several full reads. Admission is limited to 2,048
entries and 64 GiB logical data. This fits a small qualification fixture.
A single logical volume snapshot alone cannot coordinate multiple disks,
and a metadata-only backup omits the referenced bytes.

A strict reopen, direct replica checks and a known build remain mandatory
before serving a restored root. The digest alone cannot show freshness,
recover writes after the selected cut, or prove that the original data
were readable by the application. Online checkpointing, off-host copies
and power-loss qualification remain open.
