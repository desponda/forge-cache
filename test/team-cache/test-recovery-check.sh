#!/usr/bin/env bash
# Portable controls. All files and receipts here are synthetic.
set -euo pipefail
umask 077
export LC_ALL=C
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
check=$here/recovery-check.sh
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-recovery-check.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT
scratch=$(cd -- "$scratch" && pwd -P)

refuses() {
    local message=$1
    shift
    if "$@" >"$scratch/out" 2>"$scratch/err"; then
        printf 'unexpected success: %s\n' "$message" >&2
        exit 1
    fi
    [[ ! -s $scratch/out ]]
    grep -Fq -- "$message" "$scratch/err" || { cat "$scratch/err" >&2; exit 1; }
}

stage=$scratch/bundle
mkdir -p "$stage/A" "$stage/B"
for variant in A B; do
    for name in forge-service forge-team-cache forge-team-backend.target forge-team-extra.target \
        forge-team-owner@.service forge-team-pool.service forge-team-voter@.service; do
        printf '%s %s\n' "$variant" "$name" >"$stage/$variant/$name"
    done
    chmod +x "$stage/$variant/forge-service" "$stage/$variant/forge-team-cache"
done

seal() (
    cd -- "$stage"
    if command -v sha256sum >/dev/null; then
        sha256sum -- A/* B/*
    else
        shasum -a 256 -- A/* B/*
    fi >bundle.sha256
)
seal
[[ $("$check" bundle "$stage") == FORGE_STANDARD_RECOVERY_BUNDLE_PASS ]]
mv "$stage/B/forge-team-owner@.service" "$scratch/unit"
seal
refuses 'exactly seven files' "$check" bundle "$stage"
mv "$scratch/unit" "$stage/B/forge-team-owner@.service"
seal
printf '%s\n' changed >>"$stage/B/forge-team-owner@.service"
refuses 'manifest differs' "$check" bundle "$stage"
seal
mv "$stage/A/forge-team-pool.service" "$scratch/unit"
ln -s "$scratch/unit" "$stage/A/forge-team-pool.service"
refuses 'unsafe file' "$check" bundle "$stage"
rm -- "$stage/A/forge-team-pool.service"
mv "$scratch/unit" "$stage/A/forge-team-pool.service"
cp -- "$stage/B/forge-service" "$scratch/B.saved"
cp -- "$stage/A/forge-service" "$stage/B/forge-service"
seal
refuses 'distinct executable builds' "$check" bundle "$stage"
mv -- "$scratch/B.saved" "$stage/B/forge-service"

evidence=$scratch/evidence
mkdir "$evidence"
hash() { printf '%064d' "$1"; }

make_probe() {
    local cohort=$1 port=$2 present=$3 pin=$4 bytes=$5
    jq -cn --argjson id "$cohort" --argjson port "$port" --argjson on "$present" \
        --arg pin "$pin" --argjson bytes "$bytes" '
      {schema:"forge-quorum-probe-v1",port:$port,first:$id,count:1,
        verified_records:(if $on then 1 else 0 end),
        verified_bytes:(if $on then $bytes else 0 end)} +
      if $port == 19000 then {mode:(if $on then "verify" else "missing" end),
        missing_records:(if $on then 0 else 1 end)}
      elif $on then {mode:"owner-audit",owner_identity:$pin,verified_blobs:3,missing_actions:1}
      else {mode:"owner-absent",owner_identity:$pin,verified_blobs:0,missing_actions:1,missing_blobs:3}
      end'
}


produce_probe_receipts() (
    local later=$1 out=. probe=fixture_probe
    local -a clean=(offline-fixture)
    # Replace process execution only. The witness chooses the modes,
    # ports, cohort IDs and output paths.
    source "$here/recovery-witness.sh"
    timeout() {
        [[ $# == 9 && $1 == -k && $2 == 2s && $3 == 50s &&
           $4 == offline-fixture && $5 == fixture_probe ]] || return 1
        shift 4
        "$@"
    }
    fixture_probe() {
        local mode=$1 port=$2 id=$3 present pin='' bytes
        [[ $4 == 1 ]] || return 1
        case $id in 1) bytes=143641 ;; 2) bytes=156056 ;; *) return 1 ;; esac
        case $port:$mode in
            19000:verify|1910[1-3]:owner-audit) present=true ;;
            19000:missing|1910[1-3]:owner-absent) present=false ;;
            *) return 1 ;;
        esac
        if [[ $port != 19000 ]]; then pin=$(hash "$((port-19100))"); fi
        make_probe "$id" "$port" "$present" "$pin" "$bytes"
    }
    audit early 1 yes
    if [[ $later == true ]]; then audit late 2 yes; else audit late 2 no; fi
)

make_phase() (
    local label=$1 later=$2 receipts=3 actions=1 hits=4
    if [[ $later == true ]]; then receipts=6; actions=2; hits=6; fi
    mkdir "$evidence/$label"
    cd -- "$evidence/$label"
    hash 200 >bootstrap.sha256
    printf '\n' >>bootstrap.sha256
    local offset=0 slot
    [[ $label != restore ]] || offset=100
    for slot in 11 12 13 14 15 16 17; do
        printf '42:%s\n' "$((offset+slot))"
    done >volumes.txt
    printf '%s\n' \
        'e7f8a98765432121, started, voter3, http://127.0.0.1:2384, http://127.0.0.1:2383, false' \
        'e7f8a98765432111, started, voter1, http://127.0.0.1:2380, http://127.0.0.1:2379, false' \
        'e7f8a98765432112, started, voter2, http://127.0.0.1:2382, http://127.0.0.1:2381, false' \
        >voters.txt
    jq -cn --argjson receipts "$receipts" --argjson actions "$actions" '
      {state:"active",revision:2,generation:1,groups:[[19101,19102,19103]],aborts:0,
        destination:null,weight:null,worker_revision:null,repairs:0,acks:2,
        objects:$receipts,actions:$actions}' >status.json
    jq -cn --arg receipts "$receipts" --arg actions "$actions" --arg a "$(hash 1)" \
        --arg b "$(hash 2)" --arg c "$(hash 3)" '
      {schema:"forge-quorum-capacity-v1",state:"active",generation:1,revision:2,acks:2,
        complete:true,destination:null,replacement_history:{used:"0"},
        catalog:{repairs:{used:"0"},receipts:{used:$receipts},actions:{used:$actions}},
        groups:[{ports:[19101,19102,19103],owners:(
            [$a,$b,$c] | to_entries | map({port:(19101+.key),expected_member:.value,status:"ok",
                capacity:{segment_writable:true,reserved_tail_bytes:"0"}}))}]}' >capacity.json
    local kind rows i length
    for kind in receipts actions; do
        length=$receipts
        [[ $kind != actions ]] || length=$actions
        rows="[]"
        for ((i=1; i<=length; i++)); do
            rows=$(jq -c --arg digest "$(hash "$((i+100))")" --arg closure "$(hash "$((i+150))")" \
                '. + [{sha256:$digest,size:"4096",mod_revision:"25",
                dependency_count:3,closure_sha256:$closure}]' <<<"$rows")
        done
        jq -cn --arg kind "$kind" --argjson entries "$rows" '
          {schema:"forge-quorum-inventory-v1",generation:1,revision:25,placement_revision:2,
            kind:$kind,remaining:0,next_cursor:null,entries:$entries}' >"$kind.json"
    done
    produce_probe_receipts "$later"
    local contrast first
    for contrast in early late; do
        if [[ $contrast == early ]]; then first=70; else first=72; fi
        {
            if [[ $contrast == early ]]; then
                printf '%s-early: 6 remote hits, 0 local executions\n' "$label"
            else
                printf '%s-late: %s remote hits, %s local executions\n' "$label" "$hits" "$((6-hits))"
            fi
            printf 'admin.bundle 17 %s\nadmin.sources 3 %s\n' "$(hash "$first")" "$(hash "$((first+1))")"
            printf 'isolated.bundle 17 %s\nisolated.sources 3 %s\n' "$(hash 89)" "$(hash 90)"
            printf 'shop.bundle 17 %s\nshop.sources 3 %s\n' "$(hash 91)" "$(hash 92)"
        } >"$contrast.bazel"
    done
)

make_phase a false
make_phase b true
make_phase rollback true
make_phase restore false
for file in capture archive-before restore-copy activated archive-after; do
    operation=verify
    if [[ $file == capture ]]; then operation=capture; fi
    if [[ $file == restore-copy ]]; then operation=restore; fi
    jq -cn --arg op "$operation" --arg digest "$(hash 67)" '
        {schema:"forge-team-copy-v1",operation:$op,sha256:$digest,owners:3,
         files:14,logical_bytes:"1024"}' >"$evidence/$file.json"
done
printf '1\n' >"$evidence/incomplete.exit"
: >"$evidence/incomplete.out"
printf 'Error: all enrolled owner directories are required\n' >"$evidence/incomplete.err"
[[ $("$check" evidence "$evidence") == FORGE_STANDARD_RECOVERY_EVIDENCE_PASS ]]

# The old friendly names cannot substitute for either numeric port receipt.
for cohort in early late; do
    numeric="$evidence/a/$cohort.19000.json"
    alias="$evidence/a/$cohort.router.json"
    mv -- "$numeric" "$alias"
    refuses "missing or unsafe file: $cohort.19000.json" "$check" evidence "$evidence"
    mv -- "$alias" "$numeric"
done

reject_change() {
    local file=$1 expression=$2 message=$3
    cp -- "$evidence/$file" "$scratch/original"
    jq -c "$expression" "$scratch/original" >"$evidence/$file"
    refuses "$message" "$check" evidence "$evidence"
    mv -- "$scratch/original" "$evidence/$file"
}

reject_change b/status.json '.acks=3' 'original active two-ack triple'
reject_change restore/late.19103.json '.missing_blobs=2' 'direct owner audit differs'
reject_change rollback/early.19102.json '.owner_identity="wrong"' 'direct owner audit differs'
reject_change restore/late.19000.json '.mode="verify"' 'router closure differs'
reject_change a/actions.json '.next_cursor="more"' 'incomplete or mismatched actions inventory'
reject_change archive-after.json '.logical_bytes="1025"' 'wrong or changed archive cut'
reject_change restore/actions.json '.entries[0].closure_sha256 = "a"*64' 'earlier A catalog'

# Rows at the inventory cut are valid. Future rows cannot be authorized by
# reporting the same impossible inventory in B and after binary rollback.
for kind in receipts actions; do
    for label in b rollback; do
        file="$evidence/$label/$kind.json"
        cp -- "$file" "$scratch/$label-$kind"
        jq -c '.entries[-1].mod_revision = ((.revision + 1) | tostring)' \
            "$scratch/$label-$kind" >"$file"
    done
    refuses 'invalid inventory row' "$check" evidence "$evidence"
    for label in b rollback; do
        mv -- "$scratch/$label-$kind" "$evidence/$label/$kind.json"
    done
done

# A complete older inventory is still the wrong outcome for binary rollback.
for file in status.json capacity.json receipts.json actions.json; do
    cp -- "$evidence/rollback/$file" "$scratch/$file"
    cp -- "$evidence/a/$file" "$evidence/rollback/$file"
done
refuses 'A rollback must retain the B catalog' "$check" evidence "$evidence"
for file in status.json capacity.json receipts.json actions.json; do
    mv -- "$scratch/$file" "$evidence/rollback/$file"
done

cp -- "$evidence/restore/volumes.txt" "$scratch/restored-volumes"
cp -- "$evidence/a/volumes.txt" "$evidence/restore/volumes.txt"
refuses 'expected original directories through rollback' "$check" evidence "$evidence"
mv -- "$scratch/restored-volumes" "$evidence/restore/volumes.txt"

# The stopped-copy refusal must also leave the requested destination absent.
mkdir "$evidence/must-not-exist"
refuses 'incomplete-copy destination exists' "$check" evidence "$evidence"
rmdir -- "$evidence/must-not-exist"
ln -s "$evidence/missing-target" "$evidence/must-not-exist"
refuses 'incomplete-copy destination exists' "$check" evidence "$evidence"
rm -- "$evidence/must-not-exist"

# The restore replaces the root on the same filesystem as the held original.
mv -- "$evidence/restore/volumes.txt" "$scratch/restored-volumes"
sed 's/^42:/43:/' "$scratch/restored-volumes" >"$evidence/restore/volumes.txt"
refuses 'restored directories must share the original filesystem' "$check" evidence "$evidence"
mv -- "$scratch/restored-volumes" "$evidence/restore/volumes.txt"

printf '124\n' >"$evidence/incomplete.exit"
refuses 'expected incomplete-copy refusal' "$check" evidence "$evidence"
printf '1\n' >"$evidence/incomplete.exit"
[[ $("$check" evidence "$evidence") == FORGE_STANDARD_RECOVERY_EVIDENCE_PASS ]]
printf '%s\n' FORGE_STANDARD_RECOVERY_CONTROLS_PASS
