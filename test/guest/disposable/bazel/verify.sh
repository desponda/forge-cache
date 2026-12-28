#!/bin/sh
# Offline verifier for the fixed and rolling disposable Bazel rehearsals.
set -eu
LC_ALL=C; export LC_ALL
fail() { printf 'disposable Bazel verify: %s\n' "$*" >&2; exit 1; }
live=0
case "$#:${4-}" in
    3:) ;;
    4:--live) live=1 ;;
    *) fail 'usage: verify.sh ABS_LAB EXPECTED_REVISION EXPECTED_SHA256 [--live]' ;;
esac
phases='fresh reopen restored'
slots='1 2 3 4 5 6 7'
extras=
if [ "$live" = 1 ]; then
    phases="$phases steady"
    slots="$slots 8 9"
    extras='fleet.sh live.sh'
fi
expected_revision=$2
expected_inputs_sha256=$3
case $expected_revision in *[!0-9a-f]*|'') fail 'invalid expected service revision' ;; esac
[ "${#expected_revision}" -eq 40 ] || fail 'expected service revision must be 40 lowercase hex digits'
case $expected_inputs_sha256 in *[!0-9a-f]*|'') fail 'invalid expected input receipt digest' ;; esac
[ "${#expected_inputs_sha256}" -eq 64 ] || fail 'expected input receipt digest must be 64 lowercase hex digits'
BAZEL_SHA256=2d86d36db0c9af15747ff02a80e6db11a45d68f868ea8f62f489505c474f0099
case $1 in /*) input=$1 ;; *) fail 'LAB must be an absolute path' ;; esac
[ -d "$input" ] && [ ! -L "$input" ] || fail 'LAB must be a real directory'
lab=$(CDPATH= cd -P "$input" && pwd -P) || fail 'cannot resolve LAB'

regular() {
    [ -f "$1" ] && [ ! -L "$1" ] || fail "missing regular file $1"
    bytes=$(wc -c <"$1" | tr -d '[:space:]')
    case $bytes in ''|*[!0-9]*) fail "invalid file size $1" ;; esac
    [ "$bytes" -le "$2" ] || fail "file too large: $1"
}
newline() {
    [ "$(tail -c 1 "$1" | od -An -tu1 | tr -d '[:space:]')" = 10 ] ||
        fail "missing final LF: $1"
}
hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        set -- $(sha256sum "$1")
    else
        set -- $(shasum -a 256 "$1")
    fi
    printf '%s\n' "$1"
}
hash_stream() {
    if command -v sha256sum >/dev/null 2>&1; then
        set -- $(sha256sum)
    else
        set -- $(shasum -a 256)
    fi
    printf '%s\n' "$1"
}

# Manifests contain only generated, relative names. Bound rows and manifest
# size before hashing so malformed input cannot turn verification into a scan.
check_manifest() {
    manifest=$1 base=$2 kind=$3
    regular "$manifest" 65536
    newline "$manifest"
    awk -v kind="$kind" -v phases="$phases" -v staged_list="$staged" -v last_slot="$last_slot" '
        function fail() { exit 1 }
        BEGIN {
            expected["Image"]=1; expected["initrd"]=1; expected["host"]=1; expected["source-commit"]=1
            n = split(staged_list, staged, " ")
            count = split(phases, phase, " ")
            for (p=1;p<=count;p++)
                for (i=1;i<=n;i++) expected[phase[p] "/bin/" staged[i]]=1
            input_count=4+n*count
        }
        {
            if (length($0) < 67 || substr($0,65,2)!="  ") fail()
            digest=substr($0,1,64); path=substr($0,67)
            if (digest !~ /^[0-9a-f]+$/ || length(digest)!=64 || path=="" || path ~ /[^A-Za-z0-9._\/-]/) fail()
            if (kind=="input") {
                if (!(path in expected)) fail()
            } else if (path!="host.log" && !(path ~ /^node[1-9]\.log$/ && substr(path,5,1)+0<=last_slot) &&
                       path !~ /^bin\/[A-Za-z0-9._-]+$/) fail()
            if (seen[path]++ || ++rows>128) fail()
        }
        END { if (NR==0 || rows==0 || (kind=="input" && rows!=input_count)) exit 1 }
    ' "$manifest" || fail "invalid manifest paths or framing: $manifest"
    covered=" "
    while IFS= read -r line || [ -n "$line" ]; do
        digest=${line%%  *}
        name=${line#*  }
        [ "$line" = "$digest  $name" ] || fail "invalid manifest row: $manifest"
        [ -f "$base/$name" ] && [ ! -L "$base/$name" ] || fail "missing sealed file $base/$name"
        if [ "$kind" = input ]; then
            case $name in
                Image) limit=50331648 ;;
                initrd) limit=16777216 ;;
                host|*/bin/*) limit=134217728 ;;
                source-commit) limit=41 ;;
            esac
            regular "$base/$name" "$limit"
            [ -s "$base/$name" ] || fail "empty staged input $base/$name"
        elif [ "$name" = host.log ] || { case $name in node[1-9].log) true ;; *) false ;; esac; }; then
            regular "$base/$name" 1048576
        else
            regular "$base/$name" 134217728
        fi
        [ "$(hash_file "$base/$name")" = "$digest" ] || fail "digest mismatch: $base/$name"
        covered="$covered$name "
    done <"$manifest"
}
is_covered() {
    case $covered in *" $1 "*) return 0 ;; *) return 1 ;; esac
}

# Check all directories and bounded files before opening either manifest or
# hashing any staged input. The manifests themselves are bounded separately.
for phase in $phases; do
    dir=$lab/$phase
    [ -d "$dir" ] && [ ! -L "$dir" ] && [ -d "$dir/bin" ] && [ ! -L "$dir/bin" ] ||
        fail "missing real phase directory $phase"
done
for name in Image initrd host; do
    case $name in Image) limit=50331648 ;; initrd) limit=16777216 ;; host) limit=134217728 ;; esac
    regular "$lab/$name" "$limit"
    [ -s "$lab/$name" ] || fail "empty lab input $name"
done
regular "$lab/source-commit" 41
[ "$(wc -c <"$lab/source-commit" | tr -d '[:space:]')" -eq 41 ] || fail 'source-commit must be 40 hex digits and LF'
newline "$lab/source-commit"
awk 'NR==1 && length($0)==40 && $0 !~ /[^0-9a-f]/ { valid=1 } END { exit !(NR==1 && valid) }' "$lab/source-commit" ||
    fail 'invalid source-commit'
[ "$(cat "$lab/source-commit")" = "$expected_revision" ] || fail 'service revision differs from operator expectation'

staged='BUILD.bazel bazel bazel-run.sh bootstrap.sh client.sh fixture.sh forge-service probe.sh quorum-probe refusal-proof relay rootfs.tgz run.sh'
last_slot=7
if [ "$live" = 1 ]; then staged="$staged $extras"; last_slot=9; fi

marker_allowed() {
    case $1 in
        members|go|finish|cas0-cut|routes-closed) return 0 ;;
        candidates|roots|active-[012]-[12]|verified-[012]|prepared-[12]-[12]|prepare-[12]|mixed-[12]|finish-[12])
            [ "$live" = 1 ] ;;
        *) return 1 ;;
    esac
}
for phase in $phases; do
    dir=$lab/$phase
    for name in $staged; do
        regular "$dir/bin/$name" 134217728
        [ -s "$dir/bin/$name" ] || fail "empty staged input $phase/bin/$name"
    done
    [ "$(hash_file "$dir/bin/bazel")" = "$BAZEL_SHA256" ] ||
        fail "untrusted Bazel 7.6.1 bytes in $phase/bin/bazel"
    for path in "$dir"/bin/*; do
        [ -f "$path" ] && [ ! -L "$path" ] || fail "unexpected non-file in $phase/bin"
        case " $staged " in
            *" ${path##*/} "*) ;;
            *) marker_allowed "${path##*/}" || fail "unexpected staged file $phase/${path##*/}" ;;
        esac
    done
    for path in "$dir"/bin/.[!.]* "$dir"/bin/..?*; do
        [ ! -e "$path" ] && [ ! -L "$path" ] || fail "hidden input in $phase/bin"
    done
done
regular "$lab/inputs.sha256" 65536
[ "$(hash_file "$lab/inputs.sha256")" = "$expected_inputs_sha256" ] ||
    fail 'inputs.sha256 differs from operator-retained preboot receipt'
check_manifest "$lab/inputs.sha256" "$lab" input
input_covered=$covered
for name in Image initrd host source-commit; do
    case $input_covered in *" $name "*) ;; *) fail "unsealed lab input $name" ;; esac
done
for name in $staged; do
    reference=$(awk -v want="fresh/bin/$name" 'substr($0,67)==want { print substr($0,1,64) }' "$lab/inputs.sha256")
    [ -n "$reference" ] || fail "missing input digest fresh/bin/$name"
    for phase in ${phases#fresh }; do
        observed=$(awk -v want="$phase/bin/$name" 'substr($0,67)==want { print substr($0,1,64) }' "$lab/inputs.sha256")
        [ "$observed" = "$reference" ] || fail "staged input differs across boots: $name"
    done
done
for phase in $phases; do
    dir=$lab/$phase
    regular "$dir/host.log" 1048576
    newline "$dir/host.log"
    for slot in $slots; do
        regular "$dir/node$slot.log" 1048576
        newline "$dir/node$slot.log"
    done
    regular "$dir/evidence.sha256" 65536
    regular "$dir/bin/members" 284
    newline "$dir/bin/members"
    for marker in go finish; do regular "$dir/bin/$marker" 0; done
    if [ "$phase" = reopen ]; then
        for marker in cas0-cut routes-closed; do regular "$dir/bin/$marker" 0; done
    else
        for marker in cas0-cut routes-closed; do
            [ ! -e "$dir/bin/$marker" ] && [ ! -L "$dir/bin/$marker" ] || fail "unexpected $phase marker $marker"
        done
    fi
    check_manifest "$dir/evidence.sha256" "$dir" evidence
    is_covered host.log || fail "unsealed transcript $phase/host.log"
    for slot in $slots; do
        is_covered "node$slot.log" || fail "unsealed transcript $phase/node$slot.log"
    done
    for path in "$dir"/bin/*; do
        [ -f "$path" ] && [ ! -L "$path" ] || fail "unexpected non-file in $phase/bin"
        rel=bin/${path##*/}
        is_covered "$rel" || fail "unsealed phase input or marker $phase/$rel"
        if ! marker_allowed "${path##*/}"; then
            case $input_covered in *" $phase/$rel "*) ;; *) fail "unsealed staged input $phase/$rel" ;; esac
        elif [ "$live" = 1 ]; then
            regular "$path" 1024
        fi
    done
done
cmp -s "$lab/fresh/bin/members" "$lab/reopen/bin/members" || fail 'roster changed on reopen'
cmp -s "$lab/fresh/bin/members" "$lab/restored/bin/members" || fail 'roster changed after restoration'

if [ "$live" = 1 ]; then
    [ "$(uname -sm)" = 'Darwin arm64' ] || fail 'live transcript replay requires the staged Apple silicon host tool'
    codesign --verify --strict "$lab/host"
    exec "$lab/host" --verify-live "$lab"
fi

# Extract the four canonical pins for independent comparison with guest rows.
pins=$(awk -F'[=,]' '
    NR==1 && NF==4 && $1=="19101" && $3=="19102" { a=$2; b=$4; next }
    NR==2 && NF==4 && $1=="19201" && $3=="19202" { c=$2; d=$4; next }
    { bad=1 }
    END {
        if (NR!=2 || bad || length(a)!=64 || length(b)!=64 || length(c)!=64 || length(d)!=64 ||
            a ~ /[^0-9a-f]/ || b ~ /[^0-9a-f]/ || c ~ /[^0-9a-f]/ || d ~ /[^0-9a-f]/ ||
            a ~ /^0+$/ || b ~ /^0+$/ || c ~ /^0+$/ || d ~ /^0+$/ ||
            a==b || a==c || a==d || b==c || b==d || c==d) exit 1
        print a, b, c, d
    }
' "$lab/fresh/bin/members") || fail 'invalid or duplicate roster pins'
set -- $pins
cas0=$1 cas1=$2 action0=$3 action1=$4
layout_body() {
    printf 'forge-disposable-layout-v1\n'
    awk 'NR==1 {print "cas " $0} NR==2 {print "actions " $0} END {if (NR != 2) exit 1}' \
        "$lab/fresh/bin/members"
}
layout_body_sha256=$(layout_body | hash_stream)
expected_layout_sha256=$({ layout_body; printf 'sha256 %s\n' "$layout_body_sha256"; } | hash_stream)

awk -v root="$lab" -v cas0="$cas0" -v cas1="$cas1" -v action0="$action0" -v action1="$action1" \
    -v expected_layout="$expected_layout_sha256" '
function bad(m) { print "disposable Bazel verify: " FILENAME ":" FNR ": " m > "/dev/stderr"; failed=1; exit 1 }
function hex(v) { return length(v)==64 && v !~ /[^0-9a-f]/ && v !~ /^0+$/ }
function nat(v) { return v ~ /^(0|[1-9][0-9]*)$/ }
function uuid(v, x) {
    if (length(v)!=36 || substr(v,9,1)!="-" || substr(v,14,1)!="-" || substr(v,19,1)!="-" || substr(v,24,1)!="-") return 0
    x=v; gsub(/-/,"",x); return length(x)==32 && x !~ /[^0-9a-f]/
}
function parse(n,i,p,k) {
    for (k in a) delete a[k]
    n=split($0,w," ")
    for (i=2;i<=n;i++) {
        p=index(w[i],"="); if (p<2) return 0
        k=substr(w[i],1,p-1); if (k in a) return 0
        a[k]=substr(w[i],p+1)
    }
    return n
}
function val(k) { return a[k] }
function event(p,s,v) { seq[p,s]=seq[p,s] " " v }
function host_event(p,v) { hs[p]=hs[p] " " v }
FNR==1 {
    rel=substr(FILENAME,length(root)+2); split(rel,path,"/"); phase=path[1]
    if (phase!="fresh" && phase!="reopen" && phase!="restored") bad("unexpected phase file")
    host=(path[2]=="host.log")
    slot=host?0:substr(path[2],5,1)+0
}
{ sub(/\r$/, "") }
host && /^HOST_/ {
    n=parse(); k=w[1]; ms=val("ms")
    if (!n || !nat(ms) || (host_ms_seen[phase] && ms+0<host_ms[phase]+0)) bad("malformed or reordered host event")
    host_ms_seen[phase]=1; host_ms[phase]=ms
    if (k=="HOST_PHASE" || k=="HOST_COMPLETE") {
        if (n!=3 || val("phase")!=phase) bad("host phase mismatch")
        host_event(phase,k=="HOST_PHASE"?"PHASE":"COMPLETE")
    } else if (k=="HOST_DISK") {
        s=val("slot"); d=val("id")
        if (n!=4 || s !~ /^[1-7]$/ || d !~ /^[0-9]+:[0-9]+$/ || disk[phase,s]!="" || disk_seen[phase,d]++) bad("invalid or duplicate disk event")
        disk[phase,s]=d; host_event(phase,"DISK-" s)
    } else if (k=="HOST_MARK") {
        name=val("name")
        if (n!=3 || (name!="members" && name!="go" && name!="finish" && name!="cas0-cut" && name!="routes-closed")) bad("invalid marker event")
        host_event(phase,"MARK-" name)
    } else if (k=="HOST_CUT_REQUEST" || k=="HOST_CUT_CONFIRMED") {
        if (n!=3 || phase!="reopen" || val("slot")!="3") bad("invalid CAS cut event")
        host_event(phase,k=="HOST_CUT_REQUEST"?"CUT-REQUEST":"CUT-CONFIRMED")
    } else if (k=="HOST_LAN") {
        if (n!=5 || val("sent") !~ /^[1-9][0-9]*$/ || val("drops")!="0" || val("retries") !~ /^(0|[1-9][0-9]*)$/) bad("invalid LAN totals")
        host_event(phase,"LAN")
    } else bad("unknown host event " k)
    next
}
!host && /^DLAB_/ {
    n=parse(); k=substr(w[1],6); b=val("boot")
    if (!n || val("slot")!=slot || val("phase")!=phase || !uuid(b)) bad("malformed guest event")
    if (k=="BOOT") {
        if (n!=4 || boot[phase,slot]!="" || boot_seen[b]++) bad("duplicate boot identity")
        boot[phase,slot]=b; event(phase,slot,"BOOT"); next
    }
    if (boot[phase,slot]!=b) bad("event before matching boot")
    if (k=="PIN") {
        p=val("pin")
        if (n!=5 || slot<3 || slot>6 || pin[phase,slot]!="" || !hex(p)) bad("invalid owner pin")
        pin[phase,slot]=p; event(phase,slot,"PIN")
    } else if (k=="READY") {
        v=val("layout")
        if (n!=5 || (slot>=3 && slot<=6 && pin[phase,slot]=="") || !hex(v) || v!=expected_layout ||
            (layout[phase]!="" && layout[phase]!=v)) bad("invalid layout readiness")
        layout[phase]=v; event(phase,slot,"READY")
    } else if (k=="BAZEL") {
        mode=val("mode"); first=val("first"); second=val("second")
        if (n!=7 || slot!=7 || first !~ /^[0-9]+,[0-9]+$/ || second !~ /^[0-9]+,[0-9]+$/) bad("malformed Bazel receipt")
        if (phase=="fresh" && (checked[phase] || bazel[phase]++ || mode!="seed" || first!="2,0" || second!="0,2")) bad("seed receipt differs")
        else if (phase=="reopen") {
            if (mode=="warm") { if (checked[phase] || warm++ || first!="0,2" || second!="0,2") bad("warm receipt differs") }
            else if (mode=="down") { if (!checked[phase] || down++ || first!="1,1" || second!="1,1") bad("outage receipt differs") }
            else bad("unexpected reopen Bazel mode")
            bazel[phase]++
        } else if (phase=="restored" && (checked[phase] || bazel[phase]++ || mode!="return" || first!="0,2" || second!="0,2")) bad("restored receipt differs")
        event(phase,slot,"BAZEL")
    } else if (k=="CHECKED") {
        if (n!=4 || slot!=7 || checked[phase]++) bad("invalid client CHECKED")
        event(phase,slot,"CHECKED")
    } else if (k=="DEGRADED") {
        if (n!=4 || slot!=7 || phase!="reopen" || degraded++) bad("invalid client DEGRADED")
        event(phase,slot,"DEGRADED")
    } else if (k=="CLOSED") {
        if (n!=4 || (slot!=1 && slot!=2) || phase!="reopen" || closed[slot]++) bad("invalid edge CLOSED")
        event(phase,slot,"CLOSED")
    } else if (k=="DONE") {
        if (n!=4 || done[phase,slot]++) bad("duplicate DONE")
        event(phase,slot,"DONE")
    } else bad("unsupported DLAB row " w[1])
    next
}
!host && /^FORGE_VM_EXIT=/ {
    if ($0!="FORGE_VM_EXIT=0" || exited[phase,slot]++) bad("nonzero or duplicate VM exit")
    event(phase,slot,"EXIT"); next
}
END {
    if (failed) exit 1
    phases[1]="fresh"; phases[2]="reopen"; phases[3]="restored"
    for (pi=1;pi<=3;pi++) {
        p=phases[pi]; expected=" PHASE"
        for (s=1;s<=7;s++) expected=expected " DISK-" s
        expected=expected " MARK-members MARK-go"
        if (p=="reopen") expected=expected " CUT-REQUEST CUT-CONFIRMED MARK-cas0-cut MARK-routes-closed"
        expected=expected " MARK-finish LAN COMPLETE"
        if (hs[p]!=expected) bad(p " host event order differs")
        for (s=1;s<=7;s++) {
            if (disk[p,s]=="" || boot[p,s]=="") bad(p " missing disk or boot at slot " s)
            if (p!="fresh" && disk[p,s]!=disk["fresh",s]) bad("disk identity changed at slot " s)
            want=" BOOT"
            if (s>=3 && s<=6) {
                if (pin[p,s]!=((s==3)?cas0:(s==4)?cas1:(s==5)?action0:action1)) bad("pin differs from roster at slot " s)
                if (p!="fresh" && pin[p,s]!=pin["fresh",s]) bad("pin changed at slot " s)
                want=want " PIN"
            } else if (pin[p,s]!="") bad("unexpected pin at slot " s)
            want=want " READY"
            if (s==7) {
                if (p=="fresh") want=want " BAZEL CHECKED"
                else if (p=="reopen") want=want " BAZEL CHECKED BAZEL DEGRADED"
                else want=want " BAZEL CHECKED"
            } else if (p=="reopen" && (s==1 || s==2)) want=want " CLOSED"
            if (!(p=="reopen" && s==3)) want=want " DONE EXIT"
            if (seq[p,s]!=want) bad(p " node" s " event order differs: " seq[p,s])
        }
        if (layout[p]=="" || (p!="fresh" && layout[p]!=layout["fresh"])) bad(p " layout changed")
    }
    for (s=1;s<=7;s++) for (pi=1;pi<=3;pi++)
        if (boot[phases[pi],s]=="") bad("missing boot")
    if (bazel["fresh"]!=1 || bazel["reopen"]!=2 || bazel["restored"]!=1 || warm!=1 || down!=1 || degraded!=1) bad("Bazel receipt count differs")
    if (failed) exit 1
    print "FORGE_DISPOSABLE_BAZEL_TRANSCRIPT_PASS " root
}
' "$lab/fresh/host.log" "$lab/fresh/node1.log" "$lab/fresh/node2.log" "$lab/fresh/node3.log" "$lab/fresh/node4.log" "$lab/fresh/node5.log" "$lab/fresh/node6.log" "$lab/fresh/node7.log" \
  "$lab/reopen/host.log" "$lab/reopen/node1.log" "$lab/reopen/node2.log" "$lab/reopen/node3.log" "$lab/reopen/node4.log" "$lab/reopen/node5.log" "$lab/reopen/node6.log" "$lab/reopen/node7.log" \
  "$lab/restored/host.log" "$lab/restored/node1.log" "$lab/restored/node2.log" "$lab/restored/node3.log" "$lab/restored/node4.log" "$lab/restored/node5.log" "$lab/restored/node6.log" "$lab/restored/node7.log"
