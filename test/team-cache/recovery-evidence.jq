# Inputs are bounded, ordered records emitted by recovery-check.sh.
def require($ok; $message): if $ok then . else error($message) end;
def hash: type == "string" and test("^[0-9a-f]{64}$") and test("[1-9a-f]");
def decimal: type == "string" and test("^(0|[1-9][0-9]*)$");
def positive: type == "number" and . >= 1 and . < 9007199254740992 and . == floor;
def triple: [19101,19102,19103];

def voter_ids:
    split("\n") |
    require(length == 4 and .[-1] == ""; "expected three voter rows with final LF") |
    .[:3] | map(split(", ") |
        require(length == 6 and (.[0] | test("^[0-9a-f]{1,16}$") and test("[1-9a-f]"))
            and .[1] == "started" and .[5] == "false"; "invalid voter identity")) |
    sort_by(.[2]) |
    require(([.[].[0]] | unique | length) == 3; "duplicate voter identity") |
    to_entries |
    map(.key as $i | .value |
        require(.[2] == "voter\($i+1)" and .[3] == "http://127.0.0.1:\(2380+2*$i)"
            and .[4] == "http://127.0.0.1:\(2379+2*$i)"; "unexpected voter endpoint") |
        .[0]);

def bazel_report($name; $hits):
    split("\n") |
    require(length == 8 and .[-1] == ""
        and .[0] == "\($name): \($hits) remote hits, \(6-$hits) local executions";
        "unexpected Bazel disposition for \($name)") |
    .[1:7] | map(split(" ") |
        require(length == 3 and (.[1] | decimal and . != "0") and (.[2] | hash);
            "invalid Bazel output receipt")) |
    require(map(.[0]) == ["admin.bundle","admin.sources","isolated.bundle","isolated.sources",
        "shop.bundle","shop.sources"]; "unexpected Bazel outputs");

def inventory($kind; $state; $count):
    require(.schema == "forge-quorum-inventory-v1" and .kind == $kind
        and .generation == 1 and .placement_revision == $state.revision
        and (.revision | positive) and .revision >= .placement_revision
        and .remaining == 0 and has("next_cursor") and .next_cursor == null
        and (.entries | type == "array" and length == $count and length <= 64);
        "incomplete or mismatched \($kind) inventory") |
    .revision as $cut | .entries |
    # The checked cut is below 2^53. Bound conversion and reject later rows.
    require(all(.[]; (.sha256 | hash) and (.size | decimal)
        and (.mod_revision | decimal and length <= 16
            and (tonumber | . >= 1 and . <= $cut))); "invalid inventory row") |
    require((map([.sha256,.size]) | unique | length) == length; "duplicate inventory row");

def probe($id; $present; $ports; $pins):
    (if $id == 1 then 143641 else 156056 end) as $bytes |
    require(length == 4 and all(.[]; .schema == "forge-quorum-probe-v1"
        and .first == $id and .count == 1); "incomplete probe cohort \($id)") |
    require(.[0] | .port == 19000
        and .mode == (if $present then "verify" else "missing" end)
        and .verified_records == (if $present then 1 else 0 end)
        and .verified_bytes == (if $present then $bytes else 0 end)
        and .missing_records == (if $present then 0 else 1 end);
        "router closure differs for cohort \($id)") |
    .[1:] | to_entries |
    require(all(.[]; .key as $i | .value |
        .port == $ports[$i] and .owner_identity == $pins[$i] and .missing_actions == 1
        and (if $present then .mode == "owner-audit" and .verified_records == 1
            and .verified_blobs == 3 and .verified_bytes == $bytes
            else .mode == "owner-absent" and .verified_records == 0 and .verified_blobs == 0
            and .verified_bytes == 0 and .missing_blobs == 3 end));
        "direct owner audit differs for cohort \($id)");

def observation:
    require(length == 12; "incomplete phase records") |
    .[0] as $state | .[1] as $capacity |
    require($state.state == "active" and $state.generation == 1 and ($state.revision | positive)
        and $state.acks == 2 and $state.repairs == 0 and $state.groups == [triple]
        and ($state | has("destination") and .destination == null and .worker_revision == null
            and .aborts == 0 and (has("receipt_lanes") or has("receipt_serial") or
                has("marked_receipts") or has("rebuilding_slot") or has("retirement_grace_seconds") | not));
        "phase must use the original active two-ack triple with no format change") |
    require($capacity | .schema == "forge-quorum-capacity-v1" and .complete == true
        and .state == "active" and .generation == 1 and .revision == $state.revision and .acks == 2
        and .catalog.repairs.used == "0" and .replacement_history.used == "0"
        and .catalog.receipts.used == ($state.objects | tostring)
        and .catalog.actions.used == ($state.actions | tostring)
        and .destination == null and (.groups | length) == 1 and .groups[0].ports == triple;
        "capacity disagrees with the active, debt-free catalog") |
    ($capacity.groups[0].owners | require(map(.port) == triple and
        all(.[]; .status == "ok" and (.expected_member | hash)
            and .capacity.segment_writable == true and .capacity.reserved_tail_bytes == "0");
        "expected three writable pinned owners") | map(.expected_member)
        | require((unique | length) == 3; "duplicate owner identity")) as $pins |
    ($bootstrap | require(length == 65 and endswith("\n"); "invalid bootstrap digest line")
        | rtrimstr("\n") | require(hash; "invalid bootstrap digest")) as $config |
    ($volumes | split("\n") | require(length == 8 and .[-1] == "";
        "missing state and role directory identities") | .[:7] |
        require(all(.[]; test("^[0-9]+:[1-9][0-9]*$")) and (unique | length) == 7 and
            (map(split(":")[0]) | unique | length) == 1;
            "expected seven distinct directories on one filesystem")) as $directories |
    ($phase == "b" or $phase == "rollback") as $has_late |
    (.[2] | inventory("receipts"; $state; $state.objects)) as $receipts |
    (.[3] | inventory("actions"; $state; $state.actions) |
        require(all(.[]; (.closure_sha256 | hash) and (.dependency_count | type == "number"));
            "missing action closure evidence")) as $actions |
    (.[4:8] | probe(1; true; triple; $pins)) as $ignored_early |
    (.[8:12] | probe(2; $has_late; triple; $pins)) as $ignored_late |
    {
        identity: {config: $config, voters: ($voters | voter_ids), pins: $pins,
            generation: $state.generation, placement_revision: $state.revision},
        volumes: $directories, receipts: $receipts, actions: $actions,
        early: ($early | bazel_report(($phase + "-early"); 6)),
        late: ($late | bazel_report(($phase + "-late"); (if $has_late then 6 else 4 end)))
    };

def copy_receipt($operation):
    require(.schema == "forge-team-copy-v1" and .operation == $operation and .owners == 3
        and (.sha256 | hash) and (.files | positive and . <= 2048)
        and (.logical_bytes | decimal and . != "0"); "invalid stopped-copy receipt") |
    {sha256, owners, files, logical_bytes};

def extends($old; $new; $added):
    ($new | length) >= ($old | length) + $added and
    all($old[]; . as $row | any($new[]; . == $row));

def pair:
    require(length == 9; "incomplete phase or copy evidence") |
    .[0] as $a | .[1] as $b | .[2] as $rollback | .[3] as $restore |
    (.[4] | copy_receipt("capture")) as $cut |
    require((.[5] | copy_receipt("verify")) == $cut and
        (.[6] | copy_receipt("restore")) == $cut and
        (.[7] | copy_receipt("verify")) == $cut and
        (.[8] | copy_receipt("verify")) == $cut; "wrong or changed archive cut") |
    require(all(.[1:4][]; .identity == $a.identity and .early == $a.early and .late == $a.late);
        "identity or exact build outputs changed") |
    require($a.volumes == $b.volumes and $a.volumes == $rollback.volumes and
        all($restore.volumes[]; . as $dir | ($a.volumes | index($dir)) == null);
        "expected original directories through rollback and separate restored directories") |
    require(($restore.volumes[0] | split(":")[0]) == ($a.volumes[0] | split(":")[0]);
        "restored directories must share the original filesystem") |
    require($a.early[0][2] != $a.late[0][2] and $a.early[1][2] != $a.late[1][2]
        and $a.early[2:] == $a.late[2:];
        "the late Bazel variant must change only the admin outputs") |
    require(extends($a.receipts; $b.receipts; 3) and extends($a.actions; $b.actions; 1);
        "B lacks a disjoint acknowledged cohort") |
    require($rollback.receipts == $b.receipts and $rollback.actions == $b.actions;
        "A rollback must retain the B catalog") |
    require($restore.receipts == $a.receipts and $restore.actions == $a.actions;
        "restored cut must match the earlier A catalog") |
    "FORGE_STANDARD_RECOVERY_EVIDENCE_PASS";

if $phase == "pair" then pair else observation end
