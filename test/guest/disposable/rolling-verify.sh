#!/bin/sh
# Check the host archive independently of the live guest and launch scripts.
set -eu
export LC_ALL=C
fail() { printf 'disposable rolling verify: %s\n' "$*" >&2; exit 1; }
[ "$#" -eq 1 ] || fail 'usage: rolling-verify.sh ABS_LAB'
case $1 in /*) ;; *) fail 'expected an absolute LAB path' ;; esac
[ -d "$1" ] && [ ! -L "$1" ] || fail 'LAB must be a real directory'
cd -P "$1"

regular() {
    [ -f "$1" ] && [ ! -L "$1" ] || fail "missing regular file $1"
    [ "$(wc -c <"$1")" -le "$2" ] || fail "oversized file $1"
}
lf() { [ "$(tail -c 1 "$1" | od -An -tu1 | tr -d '[:space:]')" = 10 ]; }
hash() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi
}
sealed_hash() (
    body=$("$@")
    checksum=$(printf '%s\n' "$body" | hash)
    result=$(printf '%s\nsha256 %s\n' "$body" "${checksum%% *}" | hash)
    printf '%s\n' "${result%% *}"
)

set --
for phase in fresh reopen steady; do
    for dir in "$phase" "$phase/bin"; do
        [ -d "$dir" ] && [ ! -L "$dir" ] || fail "missing real directory $dir"
    done
    for name in host node1 node2 node3 node4 node5 node6 node7; do
        file=$phase/$name.log
        if [ "$phase:$name" = steady:node3 ]; then
            [ ! -e "$file" ] && [ ! -L "$file" ] || fail "retired slot has a steady log $file"
            continue
        fi
        regular "$file" 1048576
        if ! lf "$file"; then
            [ "$file" = reopen/node3.log ] || fail "truncated log $file"
            # A forced cut can leave non-protocol serial chatter unfinished.
            case $(tail -n 1 "$file") in
                DLAB_*|FORGE_VM_EXIT*) fail "truncated protocol row $file" ;;
            esac
        fi
        set -- "$@" "$file"
    done
    records='members candidate roots'
    gates='go finish'
    absent='ac0-cut prepare-2 mixed'
    case $phase in
        fresh)
            records="$records original-1 original-2"
            absent="$absent retired-map prepared-1 prepared-2 active-1 active-2 cas0-cut routes-closed substitute all-active"
            ;;
        reopen)
            records="$records original-1 original-2 prepared-1 prepared-2 active-1 active-2"
            gates="$gates cas0-cut routes-closed substitute all-active"
            absent="$absent retired-map"
            ;;
        steady)
            records="$records retired-map active-1 active-2"
            gates="$gates all-active"
            absent="$absent original-1 original-2 prepared-1 prepared-2 cas0-cut routes-closed substitute"
            ;;
    esac
    for name in $records; do
        file=$phase/bin/$name
        regular "$file" 2048
        lf "$file" || fail "truncated record $file"
    done
    for name in $gates; do regular "$phase/bin/$name" 0; done
    for name in $absent; do
        [ ! -e "$phase/bin/$name" ] && [ ! -L "$phase/bin/$name" ] ||
            fail "unexpected marker $phase/bin/$name"
    done
done
for file in steady/bin/* steady/bin/.[!.]* steady/bin/..?*; do
    [ -e "$file" ] || [ -L "$file" ] || continue
    case ${file##*/} in
        members|candidate|roots|retired-map|active-1|active-2|go|all-active|finish|\
        run.sh|probe.sh|fleet.sh|rolling.sh|forge-service|quorum-probe|relay) ;;
        *) fail "unexpected file $file" ;;
    esac
done
for file in steady/node*.log; do
    case ${file##*/} in node[124567].log) ;; *) fail "unexpected steady slot log $file" ;; esac
done
cmp -s reopen/bin/members steady/bin/retired-map || fail 'steady retired map changed'
for slot in 1 2; do
    cmp -s "reopen/bin/active-$slot" "steady/bin/active-$slot" ||
        fail "steady active receipt changed at slot $slot"
done

# Reconstruct the original layout and both heads from the archived inputs.
# Console evidence ties these inputs to the open stores on each boot.
layout_body() {
    awk -F '[=,]' '
    function pin(v) { return length(v)==64 && v !~ /[^0-9a-f]/ && v !~ /^0+$/ }
    NR==1 && NF==4 && $1=="19101" && pin($2) && $3=="19102" && pin($4) {
        print "forge-disposable-layout-v1"; print "cas " $0; next
    }
    NR==2 && NF==4 && $1=="19201" && pin($2) && $3=="19202" && pin($4) {
        print "actions " $0; next
    }
    { exit 1 }
    END { if (NR!=2) exit 1 }
    ' fresh/bin/members
}
layout_body >/dev/null || fail 'invalid layout archive'
base=$(sealed_hash layout_body)
sorted=$(awk -F, '
function id(v) { return length(v)==64 && v !~ /[^0-9a-f]/ && v !~ /^0+$/ }
NR!=1 || NF!=2 || !id($1) || !id($2) || ("x" $1)==("x" $2) { exit 1 }
{ print (("x" $1)<("x" $2))?$0:$2 "," $1 }
' fresh/bin/roots) || fail 'invalid root roster'
[ -n "$sorted" ] || fail 'empty root roster'

# The rolling membership domain uses raw layout hash bytes in its preimage.
octets=$(printf '%s\n' "$base" | awk '
BEGIN { digits="0123456789abcdef" }
{ for(i=1;i<=length($0);i+=2)
    printf "\\0%03o",16*(index(digits,substr($0,i,1))-1)+index(digits,substr($0,i+1,1))-1 }
')
domain=$(printf 'forge-disposable-rolling-root-v1\n%b' "$octets" | hash)
fleet_body() {
    printf 'forge-disposable-live-fleet-v1\nbase %s\nroots %s\n' "${domain%% *}" "$sorted"
}
fleet=$(sealed_hash fleet_body)
cas=$(sed -n '1p' fresh/bin/members)
candidate=$(cat fresh/bin/candidate)
printf '%s\n' "$candidate" | awk '
NR!=1 || substr($0,1,6)!="19103=" || length($0)!=70 ||
    substr($0,7) ~ /[^0-9a-f]/ || substr($0,7) ~ /^0+$/ { exit 1 }
' || fail 'invalid candidate archive'
zero=$(printf '%064d' 0)
head() (
    result=$(printf 'forge-disposable-roster-v1\n%s %s %s %s\n%s\n%s\n' \
        "$base" "$fleet" "$1" "$2" "$3" "$4" | hash)
    printf '%s\n' "${result%% *}"
)
genesis=$(head 0 "$zero" initial "$cas")
replacement=$(head 1 "$genesis" "replace 0 ${cas%%,*}" "$candidate,${cas#*,}")

awk -v base="$base" -v fleet="$fleet" -v leader="${sorted%%,*}" \
    -v genesis="$genesis" -v replacement="$replacement" -v zero="$zero" '
function bad(message) {
    print "disposable rolling verify: " FILENAME ":" FNR ": " message > "/dev/stderr"
    failed=1
    exit 1
}
function hex(v) { return length(v)==64 && v !~ /[^0-9a-f]/ && v !~ /^0+$/ }
function nat(v) { return v ~ /^(0|[1-9][0-9]*)$/ }
function uuid(v,    x) {
    x=v
    gsub(/-/, "", x)
    return length(v)==36 && length(x)==32 && x !~ /[^0-9a-f]/ && x !~ /^0+$/ &&
        substr(v,9,1)=="-" && substr(v,14,1)=="-" && substr(v,19,1)=="-" && substr(v,24,1)=="-"
}
function exact(file, want, second,    actual) {
    if ((getline actual < file)!=1 || actual!=want ||
        (second!="" && ((getline actual < file)!=1 || actual!=second)) ||
        (getline actual < file)!=0) bad("archive mismatch: " file)
    close(file)
}
function receipt(p,s,kind,    initial,first,last,line,state) {
    initial=kind=="ORIGINAL"
    state=kind=="PREPARED"?"prepared":"active"
    first=initial?"19101=" pin[p,3]:"19103=" pin[p,7]
    last="19102=" pin[p,4]
    line=sprintf("{\"base_sha256\":\"%s\",\"cas\":[\"%s\",\"%s\"],\"change\":\"%s\",\"fleet_sha256\":\"%s\",\"generation\":%d,\"head_sha256\":\"%s\",\"parent_sha256\":\"%s\",\"phase\":\"%s\",\"proposal_root\":\"%s\",\"replaced_slot\":%s,\"root_id\":\"%s\"}",         base,first,last,initial?"initial":"replace",fleet,!initial,initial?genesis:replacement,         initial?zero:genesis,state,leader,initial?"null":"0",roots[p,s])
    if (json[p,s,kind]!=line) bad("incorrect " p " " kind " receipt at slot " s)
    exact(p "/bin/" tolower(kind) "-" s,line)
}
function row(p,step,i,mode,port,member,    line) {
    line="DLAB_PROBE slot=1 boot=" boot[p,1] " phase=" p " step=" step " mode=" mode " port=" port
    line=line " id=" id[i] " ac_slot=" ac[i] " cas_slot=" caslot[i]
    line=line " bytes=" (mode=="miss" || mode=="owner-absent"?0:size[i]) " pin=" member
    if (probe[p,++checked[p]]!=line) bad(p " probe row " checked[p] " differs from " line)
}
function rows(p,step,    i,lost,mode,slot,port) {
    for(i=1;i<=4;i++) {
        lost=caslot[i]==0
        if (step=="roll-seed") row(p,step,i,"seed",19000+caslot[i],"-")
        if (step=="roll-refill" && lost) row(p,step,i,"seed",19000,"-")
        mode=step=="roll-down" && lost?"miss":"verify"
        row(p,step,i,mode,19000,"-")
        row(p,step,i,mode,19001,"-")
        if (mode=="miss") continue
        slot=(step=="roll-refill" || step=="roll-steady") && lost?7:3+caslot[i]
        port=slot==7?19103:19101+caslot[i]
        row(p,step,i,"owner-audit",port,pin[p,slot])
        if (step=="roll-steady")
            row(p,step,i,"owner-absent",lost?19102:19103,pin[p,lost?4:7])
    }
}
function repeated(n,    i,text) { for(i=0;i<n;i++) text=text " PROBE"; return text }
BEGIN {
    if (!hex(base) || !hex(fleet) || !hex(leader) || !hex(genesis) || !hex(replacement) ||
        genesis==replacement) bad("cannot derive rolling hashes")
    id[1]=1; id[2]=2; id[3]=8; id[4]=12
    ac[1]=0; ac[2]=1; ac[3]=1; ac[4]=0
    caslot[1]=0; caslot[2]=1; caslot[3]=0; caslot[4]=1
    size[1]=143641; size[2]=156056; size[3]=172554; size[4]=184722
}
FNR==1 {
    split(FILENAME,path,"/")
    p=path[1]
    host=path[2]=="host.log"
    s=host?0:substr(path[2],5,1)+0
}
{ sub(/\r$/, "") }
host && /^HOST_/ {
    stamp=substr($NF,4)
    if ($NF!="ms=" stamp || !nat(stamp) || length(stamp)>12 || stamp+0<last_ms[p])
        bad("invalid host timestamp")
    last_ms[p]=stamp+0
    if (++nh[p]>32) bad("extra host events")
    if ($1=="HOST_PHASE" || $1=="HOST_COMPLETE") {
        if (NF!=3 || $2!="phase=" p) bad("invalid host phase")
        marker=substr($1,6)
    } else if ($1=="HOST_DISK") {
        slot=substr($2,6)
        dev=substr($3,4)
        if (NF!=4 || $2 !~ /^slot=[1-7]$/ || $3 !~ /^id=[0-9]+:[0-9]+$/ ||
            disk[p,slot]!="" || disks_seen[p,dev]++) bad("invalid or duplicate disk")
        disk[p,slot]=dev
        marker="DISK-" slot
    } else if ($1=="HOST_MARK") {
        if (NF!=3 || $2 !~ /^name=[a-z0-9-]+$/) bad("invalid host marker")
        marker=substr($2,6)
    } else if ($1=="HOST_CUT_REQUEST" || $1=="HOST_CUT_CONFIRMED") {
        if (NF!=3 || p!="reopen" || $2!="slot=3") bad("unexpected guest cut")
        marker=substr($1,6)
    } else if ($1=="HOST_LAN") {
        if (NF!=5 || $2 !~ /^sent=[1-9][0-9]*$/ || $3!="drops=0" ||
            $4 !~ /^retries=(0|[1-9][0-9]*)$/) bad("invalid LAN counters")
        marker="LAN"
    } else bad("unexpected host event " $1)
    hs[p]=hs[p] " " marker
    next
}
!host && /^(DLAB_|FORGE_VM_EXIT)/ {
    if (++ne[p,s]>64) bad("extra guest events")
    if ($0=="FORGE_VM_EXIT=0") { seq[p,s]=seq[p,s] " EXIT"; next }
    kind=substr($1,6)
    b=substr($3,6)
    prefix="DLAB_" kind " slot=" s " boot=" b " phase=" p
    if (!uuid(b) || index($0,prefix)!=1) bad("malformed lifecycle event")
    if (kind=="BOOT") {
        if (boot[p,s]!="" || boots_seen[b]++) bad("duplicate boot identity")
        boot[p,s]=b
    } else if (boot[p,s]!=b) bad("event before matching boot")
    if (kind=="PROBE") {
        if (s!=1 || NF!=12 || np[p]>=36) bad("unexpected probe")
        probe[p,++np[p]]=$0
    } else if (kind=="PIN" || kind=="ROOT" || kind=="BOUND" || kind=="READY") {
        field=kind=="PIN"?"pin":kind=="ROOT"?"id":kind=="BOUND"?"fleet":"layout"
        v=substr($5,length(field)+2)
        if ($0!=prefix " " field "=" v || !hex(v)) bad("invalid " kind)
        if (kind=="PIN") pin[p,s]=v
        if (kind=="ROOT") roots[p,s]=v
        if (kind=="BOUND" && ("x" v)!=("x" fleet)) bad("incorrect fleet binding")
        if (kind=="READY" && ("x" v)!=("x" base)) bad("incorrect layout digest")
    } else if (kind=="ORIGINAL" || kind=="PREPARED" || kind=="ACTIVE") {
        v=substr($5,6)
        if (NF!=5 || length(v)>1024 || $0!=prefix " json=" v || json[p,s,kind]!="")
            bad("invalid receipt marker")
        json[p,s,kind]=v
    } else if ($0!=prefix) bad("invalid marker framing")
    seq[p,s]=seq[p,s] " " kind
}
END {
    if (failed) exit 1
    for (pi=1;pi<=3;pi++) {
        p=pi==1?"fresh":pi==2?"reopen":"steady"
        if (!hex(roots[p,1]) || !hex(roots[p,2]) || roots[p,1]==roots[p,2] ||
            roots[p,1]!=roots["fresh",1] || roots[p,2]!=roots["fresh",2]) bad("root identity changed")
        exact(p "/bin/roots",roots[p,1] "," roots[p,2])
        exact(p "/bin/candidate","19103=" pin[p,7])
        if (p=="steady") old_pin=pin["reopen",3]
        else old_pin=pin[p,3]
        exact(p "/bin/members","19101=" old_pin ",19102=" pin[p,4],"19201=" pin[p,5] ",19202=" pin[p,6])
        h=" PHASE DISK-1 DISK-2"
        if (p!="steady") h=h " DISK-3"
        h=h " DISK-4 DISK-5 DISK-6 DISK-7 candidate members roots go"
        observed=hs[p]
        sub(/ original-2 original-1 /," original-1 original-2 ",observed)
        sub(/ active-2 active-1 /," active-1 active-2 ",observed)
        if (p!="steady") h=h " original-1 original-2"
        if (p=="reopen") {
            first=("x" roots[p,1])==("x" leader)?1:2
            h=h " CUT_REQUEST CUT_CONFIRMED cas0-cut routes-closed substitute prepared-" first
            h=h " prepared-" (3-first)
        }
        if (p!="fresh") h=h " active-1 active-2 all-active"
        if (observed!=h " finish LAN COMPLETE") bad(p " host event order differs")
        for (j=1;j<=7;j++) {
            if (p=="steady" && j==3) continue
            if (disk[p,j]=="" || disk[p,j]!=disk["fresh",j] || boot[p,j]=="")
                bad(p " disk or boot continuity failed at slot " j)
            tail=" DONE EXIT"
            if (j>=3) {
                if (!hex(pin[p,j]) || pin[p,j]!=pin["fresh",j] || pins_seen[p,pin[p,j]]++)
                    bad(p " changed or duplicate member pin at slot " j)
                want=" BOOT PIN READY"
                if (p=="reopen" && j==3) tail=""
            } else if (p=="steady") {
                receipt(p,j,"ACTIVE")
                want=" BOOT ROOT BOUND READY ACTIVE VERIFIED"
                if (j==1) want=want repeated(16) " RESTORED"
            } else {
                receipt(p,j,"ORIGINAL")
                want=" BOOT ROOT BOUND READY ORIGINAL"
                if (j==1) want=want repeated(p=="fresh"?16:12) " CHECKED"
                if (p=="reopen") {
                    receipt(p,j,"PREPARED")
                    receipt(p,j,"ACTIVE")
                    want=want " CLOSED"
                    if (j==1) want=want repeated(10) " DEGRADED"
                    want=want " PREPARED ACTIVE VERIFIED"
                    if (j==1) want=want repeated(14) " RESTORED"
                }
            }
            if (seq[p,j]!=want tail) bad(p " event order differs at slot " j)
        }
        if (p=="fresh") rows(p,"roll-seed")
        else if (p=="steady") rows(p,"roll-steady")
        else { rows(p,"roll-reopen"); rows(p,"roll-down"); rows(p,"roll-refill") }
        if (np[p]!=checked[p]) bad(p " extra probe rows")
    }
    print "FORGE_DISPOSABLE_ROLLING_GUEST_PASS"
}
' "$@"
