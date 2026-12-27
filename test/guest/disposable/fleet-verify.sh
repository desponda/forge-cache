#!/bin/sh
# Offline verifier for the seven-guest fleet transcript and transferred receipts.
set -eu
export LC_ALL=C
fail() { printf 'disposable fleet verify: %s\n' "$*" >&2; exit 1; }
[ "$#" -eq 1 ] || fail 'usage: fleet-verify.sh LAB'
case $1 in /*) input=$1 ;; *) input=$PWD/$1 ;; esac
[ -d "$input" ] && [ ! -L "$input" ] || fail 'LAB must be a real directory'
cd -P "$input" || fail 'cannot open LAB'

regular() {
    [ -f "$1" ] && [ ! -L "$1" ] || fail "missing regular file $1"
    [ "$(wc -c <"$1")" -le "$2" ] || fail "file too large: $1"
}
record() {
    regular "$1" 2048
    [ "$(tail -c 1 "$1" | od -An -tu1 | tr -d '[:space:]')" = 10 ] ||
        fail "missing exact LF framing: $1"
}
hash() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum
    else
        shasum -a 256
    fi
}
set --
for phase in fresh reopen; do
    for dir in "$phase" "$phase/bin"; do
        [ -d "$dir" ] && [ ! -L "$dir" ] || fail "missing real directory $dir"
    done
    for name in host node1 node2 node3 node4 node5 node6 node7; do
        file=$phase/$name.log
        regular "$file" 1048576
        set -- "$@" "$file"
    done
    names='members candidate roots active-1 active-2'
    gates='go all-active finish'
    if [ "$phase" = fresh ]; then
        names="$names prepared-1 prepared-2"
        gates="$gates prepare-2 mixed"
    fi
    for name in $names; do record "$phase/bin/$name"; done
    for name in $gates; do regular "$phase/bin/$name" 0; done
    if [ "$phase" = reopen ]; then
        for name in prepared-1 prepared-2 prepare-2 mixed; do
            [ ! -e "$phase/bin/$name" ] && [ ! -L "$phase/bin/$name" ] ||
                fail "unexpected fresh-only file on reopen: $name"
        done
    fi
    for name in ac0-cut routes-closed; do
        [ ! -e "$phase/bin/$name" ] && [ ! -L "$phase/bin/$name" ] ||
            fail "unexpected outage gate: $phase/bin/$name"
    done
done

# Layout, roster and inner stage are sealed over their respective bodies.
sealed_record() (
    body_sha=$("$@" | hash)
    "$@"
    printf 'sha256 %s\n' "${body_sha%% *}"
)

# Derive expected digests from the archived inputs. The transcript checks
# below bind those inputs to the individual guest pins and root identities.
base_body() {
    printf 'forge-disposable-layout-v1\n'
    awk 'NR==1 {print "cas " $0} NR==2 {print "actions " $0}' fresh/bin/members
}
base_sha=$(sealed_record base_body | hash)
base_sha=${base_sha%% *}

# The archive keeps slot order. The sealed fleet roster sorts raw IDs.
sorted_roots=$(awk -F, '
function id(v) { return length(v)==64 && v !~ /[^0-9a-f]/ && v !~ /^0+$/ }
NR!=1 || NF!=2 || !id($1) || !id($2) || ("x" $1)==("x" $2) { exit 1 }
{ print (("x" $1)<("x" $2) ? $0 : $2 "," $1) }
' fresh/bin/roots) || fail 'invalid fleet root roster'
fleet_body() {
    printf 'forge-disposable-live-fleet-v1\nbase %s\nroots %s\n' "$base_sha" "$sorted_roots"
}
fleet_sha=$(sealed_record fleet_body | hash)
fleet_sha=${fleet_sha%% *}

stage_body() {
    printf 'forge-disposable-live-stage-v1\nbase %s\nadd ' "$base_sha"
    cat fresh/bin/candidate
}
stage_sha=$({
    printf 'forge-disposable-fleet-stage-v1\nfleet %s\n' "$fleet_sha"
    sealed_record stage_body
} | hash)
stage_sha=${stage_sha%% *}

awk -v base="$base_sha" -v fleet="$fleet_sha" -v stage="$stage_sha" '
function bad(message) {
    print "disposable fleet verify: " FILENAME ":" FNR ": " message > "/dev/stderr"
    failed=1
    exit 1
}
function hex(v) { return length(v)==64 && v !~ /[^0-9a-f]/ && v !~ /^0+$/ }
function nat(v) { return v ~ /^(0|[1-9][0-9]*)$/ }
function uuid(v,    x) {
    x=v
    gsub(/-/, "", x)
    return length(v)==36 && length(x)==32 && x !~ /[^0-9a-f]/ &&
        substr(v,9,1)=="-" && substr(v,14,1)=="-" && substr(v,19,1)=="-" && substr(v,24,1)=="-"
}
function exact(file, want,    actual, extra) {
    if ((getline actual < file)!=1 || actual!=want || (getline extra < file)!=0)
        bad("archive mismatch: " file)
    close(file)
}
function receipt(p, s, kind,    file,line,n,i,field,parts,k,seen,want) {
    file=p "/bin/" tolower(kind) "-" s
    line=json[p,s,kind]
    exact(file,line)
    if (line !~ /^\{[^[:space:]]+\}$/) bad("malformed receipt: " file)
    want["\"phase\""]="\"" tolower(kind) "\""
    want["\"base_sha256\""]="\"" base "\""
    want["\"stage_sha256\""]="\"" stage "\""
    want["\"root_id\""]="\"" roots[p,s] "\""
    want["\"fleet_sha256\""]="\"" fleet "\""
    want["\"original_owners\""]="2"
    want["\"target_owners\""]="3"
    want["\"moved_buckets\""]="21845"
    want["\"total_buckets\""]="65536"
    n=split(substr(line,2,length(line)-2), parts,",")
    if (n!=9) bad("wrong receipt field count: " file)
    for (i=1;i<=n;i++) {
        if (split(parts[i],field,":")!=2) bad("bad receipt field: " file)
        k=field[1]
        if (!(k in want) || k in seen || ("x" field[2])!=("x" want[k]))
            bad("unexpected receipt field " k ": " file)
        seen[k]=1
    }
}
function row(p,step,i,mode,port,pin,    line) {
    line="DLAB_PROBE slot=1 boot=" boot[p,1] " phase=" p " step=" step " mode=" mode " port=" port         " id=" id[i] " ac_slot=" ac[i] " cas_slot=" cas[i] " bytes=" size[i] " pin=" pin
    if (probe[p,++checked[p]]!=line) bad(p " probe row " checked[p] " differs from " line)
}
function rows(p,step,first,last,seed,    i) {
    for (i=first;i<=last;i++) {
        if (seed) row(p,step,i,"seed",i==5?19000:19000+cas[i],"-")
        row(p,step,i,"verify",19000,"-")
        row(p,step,i,"verify",19001,"-")
        row(p,step,i,"owner-audit",19101+cas[i],pin[p,i==5?7:3+cas[i]])
    }
}
function repeated(n,    i,text) { for(i=0;i<n;i++) text=text " PROBE"; return text }
BEGIN {
    if (!hex(base) || !hex(fleet) || !hex(stage)) bad("invalid expected hashes")
    id[1]=1; id[2]=2; id[3]=8; id[4]=12; id[5]=25
    ac[1]=0; ac[2]=1; ac[3]=1; ac[4]=0; ac[5]=0
    cas[1]=0; cas[2]=1; cas[3]=0; cas[4]=1; cas[5]=2
    size[1]=143641; size[2]=156056; size[3]=172554; size[4]=184722; size[5]=192641
}
FNR==1 {
    split(FILENAME,path,"/")
    p=path[1]
    host=(path[2]=="host.log")
    s=host?0:substr(path[2],5,1)+0
}
{ sub(/\r$/, "") }
host && /^HOST_/ {
    ms=$NF
    if (ms !~ /^ms=/ || !nat(substr(ms,4)) || substr(ms,4)+0<last[p])
        bad("invalid host timestamp")
    last[p]=substr(ms,4)+0
    if (++nh[p]>24) bad("extra host events")
    if ($1=="HOST_PHASE" || $1=="HOST_COMPLETE") {
        if (NF!=3 || $2!="phase=" p) bad("invalid host phase")
        marker=substr($1,6)
    } else if ($1=="HOST_DISK") {
        slot=substr($2,6)
        dev=substr($3,4)
        if (NF!=4 || $2 !~ /^slot=[1-7]$/ || $3 !~ /^id=[0-9]+:[0-9]+$/ ||
            disk[p,slot]!="" || disk_seen[p,dev]++) bad("invalid or duplicate disk")
        disk[p,slot]=dev
        marker="DISK-" slot
    } else if ($1=="HOST_MARK") {
        if (NF!=3 || $2 !~ /^name=[a-z0-9-]+$/) bad("invalid host marker")
        marker=substr($2,6)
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
    if ($0=="FORGE_VM_EXIT=0") {
        seq[p,s]=seq[p,s] " EXIT"
        next
    }
    kind=substr($1,6)
    b=substr($3,6)
    if ($2!="slot=" s || $3!="boot=" b || !uuid(b) || $4!="phase=" p ||
        index($0,$1 " slot=" s " boot=" b " phase=" p)!=1)
        bad("malformed lifecycle event")
    if (kind=="BOOT") {
        if (boot[p,s]!="" || boot_seen[b]++) bad("duplicate boot identity")
        boot[p,s]=b
    } else if (boot[p,s]!=b) bad("event before matching boot")
    if (kind=="PROBE") {
        if (s!=1 || NF!=12 || np[p]>=35) bad("unexpected probe")
        probe[p,++np[p]]=$0
    } else if (kind=="PIN" || kind=="ROOT" || kind=="BOUND" || kind=="READY") {
        field=kind=="PIN"?"pin":kind=="ROOT"?"id":kind=="BOUND"?"fleet":"layout"
        v=substr($5,length(field)+2)
        if (NF!=5 || $0!=$1 " " $2 " " $3 " " $4 " " field "=" v || !hex(v))
            bad("invalid " kind)
        if (kind=="PIN") pin[p,s]=v
        if (kind=="ROOT") roots[p,s]=v
        if (kind=="BOUND" && ("x" v)!=("x" fleet)) bad("fleet binding differs from enrolled roots")
        if (kind=="READY" && v!=base) bad("layout digest differs from roster")
    } else if (kind=="PREPARED" || kind=="ACTIVE") {
        v=substr($5,6)
        if (NF!=5 || length(v)>1024 || $0!=$1 " " $2 " " $3 " " $4 " json=" v)
            bad("malformed receipt marker")
        json[p,s,kind]=v
    } else if ($0!=$1 " " $2 " " $3 " " $4) bad("invalid marker framing")
    seq[p,s]=seq[p,s] " " kind
}
END {
    if (failed) exit 1
    for (pi=1;pi<=2;pi++) {
        p=pi==1?"fresh":"reopen"
        suffix=" all-active finish LAN COMPLETE"
        h=" PHASE DISK-1 DISK-2 DISK-3 DISK-4 DISK-5 DISK-6 DISK-7 candidate members roots go"
        if (pi==1) {
            if (hs[p]!=h " prepared-1 prepare-2 prepared-2 active-1 mixed active-2" suffix)
                bad("fresh host event order differs")
        } else if (hs[p]!=h " active-1 active-2" suffix && hs[p]!=h " active-2 active-1" suffix)
            bad("reopen host event order differs")
        if (!hex(roots[p,1]) || !hex(roots[p,2]) || roots[p,1]==roots[p,2] ||
            roots[p,1]!=roots["fresh",1] || roots[p,2]!=roots["fresh",2]) bad("fleet identity changed")
        exact(p "/bin/roots",roots[p,1] "," roots[p,2])
        exact(p "/bin/candidate","19103=" pin[p,7])
        file=p "/bin/members"
        if ((getline x < file)!=1 || x!="19101=" pin[p,3] ",19102=" pin[p,4] ||
            (getline x < file)!=1 || x!="19201=" pin[p,5] ",19202=" pin[p,6] ||
            (getline x < file)!=0) bad("roster differs from guest pins: " file)
        close(file)
        for (j=1;j<=7;j++) {
            if (disk[p,j]=="" || disk[p,j]!=disk["fresh",j] || boot[p,j]=="")
                bad(p " disk or boot continuity failed at slot " j)
            tail=" DONE EXIT"
            if (j>=3) {
                if (!hex(pin[p,j]) || pin[p,j]!=pin["fresh",j] || pins_seen[p,pin[p,j]]++)
                    bad(p " changed or duplicate member pin at slot " j)
                want=" BOOT PIN READY"
            } else {
                want=" BOOT ROOT BOUND READY"
                if (pi==1) {
                    receipt(p,j,"PREPARED")
                    if (j==1) want=want repeated(16) " SEEDED PREPARED REFUSED ACTIVE" repeated(4) " MIXED"
                    else want=want " PREPARED ACTIVE"
                } else want=want " ACTIVE"
                receipt(p,j,"ACTIVE")
                want=want " VERIFIED"
                if (j==1) want=want repeated(15) " CHECKED"
            }
            if (seq[p,j]!=want tail) bad(p " event order differs at slot " j)
        }
        if (pi==1) { rows(p,"fleet-seed",1,4,1); rows(p,"fleet-mixed",5,5,1) }
        rows(p,pi==1?"fleet-active":"fleet-reopen",1,5,0)
        if (np[p]!=checked[p]) bad(p " extra probe rows")
    }
    print "FORGE_DISPOSABLE_FLEET_VERIFY_PASS"
}
' "$@"
