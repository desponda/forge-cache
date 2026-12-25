# Three disk-backed etcd voters

Use three disposable Linux guests on one isolated network and a fourth
router guest at `198.51.100.1/24`. Provide a separate ext4 volume mounted
read-write with `noatime` at `/data` in each voter. Keep the slot, address
and volume paired for the entire trial. Mount a private host share
read-only at `/host` and stage matching Linux etcd and etcdctl 3.7.5
executables and `voter.sh` there. The launcher supplies procfs, BusyBox
applets, loopback and the configured link. The voter checks that its
only non-loopback IPv4 address is the assigned address and refuses a
guest with a default route. The fixture uses literal IPv4 endpoints and
clears the etcd and etcdctl environments.

| Slot | Member | Address | Client port | Peer port |
| --- | --- | --- | ---: | ---: |
| 1 | voter1 | 198.51.100.2/24 | 19201 | 19301 |
| 2 | voter2 | 198.51.100.3/24 | 19202 | 19302 |
| 3 | voter3 | 198.51.100.4/24 | 19203 | 19303 |

## Fresh trial

Start all three guests together. In each guest run the following command
with its own slot. Start with unused voter volumes and an empty set of
control markers on the host share.

```sh
sh /host/voter.sh "$SLOT" fresh
```

1. Wait for `VOTER_READY slot=N` from each slot. That requires a healthy
   local endpoint and the expected three started, non-learner members
   with the exact peer and client URL assignments. Each voter persists
   its slot, the endpoint's cluster and member IDs, and the ordered voter
   IDs in `/data/quorum-voter.identity`. Its backend and WAL are under
   `/data/etcd`.
2. Publish `down1` as an empty file on the host share. Wait for
   `VOTER_DOWN slot=1`, then run the majority workload from the router
   guest. Publish `down2` only when that workload completes. Wait for
   `VOTER_DOWN slot=2` before testing minority refusal. Each down marker
   causes the named voter guest to SIGKILL and reap its own etcd child.
   Slot 3 keeps running.
3. Publish `restore` after the minority checks. Wait for both
   `VOTER_REJOINED slot=1` and `VOTER_REJOINED slot=2`. Both voters require
   the existing backend, WAL and slot receipt before startup. They then
   require health and an exact match to the stored cluster and member
   identities. Run the router's post-recovery checks before finishing.
4. Publish one shared `finish` marker so all three voters begin SIGTERM
   concurrently. Wait for `VOTER_FINISHED slot=N` and a zero exit from
   each guest before reusing the volumes. A forced kill during failure
   cleanup cannot produce a successful shutdown marker. The launcher
   owns any subsequent unmount and guest shutdown.

## Reopen trial

Start all three slots concurrently on their original mounted volumes
and links. Remove the old `finish` marker before startup. This mode
ignores the outage markers. Wait for all three `VOTER_READY slot=N` lines,
run the router's recovery checks, then publish `finish` and require all
three completion lines and exits.

```sh
sh /host/voter.sh "$SLOT" reopen
```

## Shutdown timing

The voter uses a 250-second phase budget and bounded health commands
and startup waits. Stop polling uses 100 ms sleeps with up to 50 polls
after SIGKILL and 180 after SIGTERM, for nominal waits of 5 and 18
seconds. Scheduling and process reaping can add to those intervals.
`VOTER_EXIT` records the signal, status and guest uptime immediately
before signaling and after reaping the child. Require status 137 for
the deliberate SIGKILL outage. The clean SIGTERM path accepts 0 or 143
and must finish before it emits `VOTER_FINISHED`.

A three-voter trial with the earlier five-second TERM wait failed at
shutdown. With the current TERM budget, all seven guests exited with
status zero in both phases of a subsequent fresh and reopen pair. The
observed TERM waits by slot were 7.05, 1.04 and 1.22 seconds in the
fresh phase and 1.12, 7.11 and 1.12 seconds in the reopen phase. Both fresh-phase SIGKILL
waits completed within 0.11 seconds. These are individual guest uptime
intervals from one trial pair.

Run the offline controller regression with
`sh test/guest/quorum/test-voter.sh`. It checks concurrent reopen with
one finish release, a successful slow TERM and a TERM timeout that
fails the phase.

The voter retains the first 8 KiB of the
current service log, caps client captures and emits at most 2 KiB from
each capture on failure. Use a separate host deadline for the complete
guest lifecycle. A stale `/data/.quorum-voter-lock` fails startup. Before
removing it after an interrupted launcher, establish that the previous
guest and its voter process have stopped.

The role receipt and strict reopen check validate process recovery on
the assigned volumes. Identical clones can carry the same durable IDs.
The router workload supplies the independent acknowledgement and data
checks. Three guests on one physical host give separate guest disks and
processes within a single physical failure domain. Power-loss durability
and independent host failure require separate trials.
