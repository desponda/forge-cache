# Team entrypoint shell contract

Run `sh test/team-entry/smoke.sh` after integrating the checkout's executable
`team-cache`. To check a candidate in a separate local checkout, pass its root
as the sole argument. The suite stages the entrypoint and unit files in a
disposable checkout, uses a fresh private home per case, and substitutes
the build, kit, voters, and user-manager commands. No stub opens a socket.
The test environment points both systemd bus addresses at private, absent paths.

The first start requires Linux, a reachable user manager, etcd and etcdctl
3.7.5 in the user's binary directory, and a successful build from the staged
checkout. Negative cases check that setup failures prevent later lifecycle
work. The enrollment failure deliberately leaves a partial quorum file so
the test can check preservation and backend cleanup independently.

The ready-path case holds the endpoint readiness observation while the pool
unit is already active. Start must wait for that observation before showing
the cache endpoint. Repeated start and restart after stop must preserve
the original enrollment and owner data. An independent status case keeps the
catalog healthy and the old readiness log available after the pool exits.
Status must report an inactive pool without changing the installation.
Summary uses the installed service's human-readable capacity report and the
same readiness guard. The fixtures cover partial capacity, a detached pool,
and a pool exit or invocation change during the observation.
The stop case lets the target become inactive while its owners and voters
are still draining. Stop must wait for those services or stop them
explicitly, and leave the persistent root and unrelated user units intact.
The opt-in mount cases simulate a missing mount, a lone volume marker,
loss or replacement during Cargo, restart of an enrolled installation,
and a retry after incomplete provisioning. A normal first start also
checks that no mount probe runs when neither marker is present. The
suite uses local doubles for mount checks and user units. It also
checks refusal by both live observations when the volume marker is
missing or foreign, then verifies that stop still works.
