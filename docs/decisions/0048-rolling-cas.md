# 0048. Replace a fenced one-copy disk while serving

## Decision

Offer [rolling roots](../OWNER_ROTATION.md) at creation time for a
standard disposable fleet. An operator who can fence a lost CAS owner
can put an empty store in that slot without changing client addresses.
Rebuild only missing outputs. Keep the existing action placements,
immutable layout and enrollment. This spends one persistent copy per
destination and adds no replication or repair ledger.

## Transition

The control plane supports two to eight roots. A root stores a bounded
checksummed head (at most 2 KiB) containing the current CAS roster, change,
generation, parent digest and phase. It does not accumulate one file per
change. The head identity covers the exact transition and remains the same
across its two phases. A distinct fleet identity prevents mixing reports
between fixed and rolling deployments.

1. The operator fences the old owner everywhere. Use fresh pins and ports.
   Every current group supplies its exact active report.
2. The lowest enrolled root ID selects a single successor. Without that
   rule two operators could prepare different replacements from the same
   reports and strand the fleet. Other roots require that first proposal
   in addition to the complete previous reports.
3. Preparation replaces the slot in both routing views. It permits reads
   and refuses new writes to the slot. Other writes continue. The existing
   single append uses dual reads and keeps the original write placement
   until activation.
4. Activation requires prepared or active reports for the same successor
   from every root. Once all groups use the new read view, any one can
   accept writes there. A later change requires active reports from all
   roots. A lost candidate can be recorded only under the same selected
   head with explicit fenced completion. A surviving writable owner still
   has to pass the normal probe. A subsequent change can replace the
   unavailable slot.

Publishing the head serializes writers on the identity file, checks the
parent under lock, and uses a durable rename. Listeners poll the head
every 200 ms and hold a shared lock for the installed phase. A report
needs the opposite lock exclusively and a final head check. A suspended
listener can delay the report. A crash before rename leaves a private
temporary file. The next writer can discard it under lock only after
validating the committed state. The same rule covers an interrupted
initial binding. Recover uncertain command outcomes by querying status,
including after a lost reply.

## Tradeoffs

A central catalog would coordinate updates but add a standing dependency
to a disposable cache. Transferring reports keeps the request path in
memory. It relies on trusted operators, complete enrollment and durable
local control state. Lost control roots or action stores are outside
this procedure. Replacing an old disk cannot restore its absent bytes.
Use the [shared catalog](../QUORUM.md) for replicated writes and repair.

The phase lock covers installed routing, not the lifetime of every RPC.
An upload admitted before a transition may finish on its earlier route.
Check the first frame and check again before dispatch. When an action
proof finishes, reject it if any possible source pin changed during the
walk. This does not cover the later record commit or preserve bytes
between a hit and a download. The [verification cases](../VERIFICATION.md#replace-a-live-one-copy-slot)
cover concurrent changes, paused listeners and stalled transfers.


Rolling roots accept standard layouts only. Large layouts can use the
ordinary local or fleet append with an exclusive spool per edge. Keeping
the profiles separate preserves the large path's sealed upload and
single dispatch while rolling replacement checks the slot before accepting
a buffered body and checks its new route at dispatch. Reject unsupported
profiles before writing any rolling control state.
