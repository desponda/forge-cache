#!/bin/sh
set -eu
LC_ALL=C; export LC_ALL
fail() { printf 'disposable verify: %s\n' "$*" >&2; exit 1; }
[ "$#" -eq 1 ] || fail 'usage: verify.sh LAB'
case $1 in /*) input=$1 ;; *) input=$PWD/$1 ;; esac
[ -d "$input" ] && [ ! -L "$input" ] || fail 'LAB must be a real directory'
lab=$(CDPATH= cd -P "$input" && pwd -P) || fail 'cannot resolve LAB'
for phase in fresh reopen; do
    [ -d "$lab/$phase" ] && [ ! -L "$lab/$phase" ] || fail "missing $phase directory"
    for name in host.log node1.log node2.log node3.log node4.log node5.log node6.log; do
        file=$lab/$phase/$name
        [ -f "$file" ] && [ ! -L "$file" ] || fail "missing regular log $phase/$name"
        bytes=$(wc -c <"$file" | tr -d '[:space:]')
        case $bytes in ''|*[!0-9]*) fail "invalid log size $phase/$name" ;; esac
        [ "$bytes" -le 1048576 ] || fail "log exceeds 1 MiB: $phase/$name"
    done
done

awk -v root="$lab" '
function bad(m) { print "disposable verify: " m > "/dev/stderr"; failed=1 }
function number(v) { return v ~ /^[0-9]+$/ }
function hex64(v) { return length(v)==64 && v !~ /[^0-9a-f]/ }
function uuid(v, x) {
    if (length(v)!=36 || substr(v,9,1)!="-" || substr(v,14,1)!="-" || substr(v,19,1)!="-" || substr(v,24,1)!="-") return 0
    x=v; gsub(/-/,"",x); return length(x)==32 && x !~ /[^0-9a-f]/
}
function parse(line, n,i,p,k) {
    for (k in a) delete a[k]
    n=split(line,w," ")
    for (i=2;i<=n;i++) { p=index(w[i],"="); if (p<2) return 0; k=substr(w[i],1,p-1); if (k in a) return 0; a[k]=substr(w[i],p+1) }
    return n
}
function val(k) { return a[k] }
function ev(p,s,v) { seq[p,s,++ne[p,s]]=v }
function hev(p,v) { hs[p,++nh[p]]=v }
function want(p,step,mode,port,i,pin,    bytes,line) {
    bytes=mode=="miss"?0:size[i]
    line="DLAB_PROBE slot=1 boot=" boot[p,1] " phase=" p " step=" step " mode=" mode " port=" port " id=" id[i] " ac_slot=" ac[i] " cas_slot=" cs[i] " bytes=" bytes " pin=" pin
    if (probe[p,++nw[p]]!=line) bad(p " probe sequence differs at " nw[p])
}
function probes(p,step,lost,    i,mode,pin) {
    for (i=1;i<=4;i++) {
        mode=lost && ac[i]==0 ? "miss" : "verify"
        if (step=="fresh") want(p,step,"seed",19000+cs[i],i,"-")
        want(p,step,mode,19000,i,"-")
        want(p,step,mode,19001,i,"-")
        pin=member[p,3+cs[i]]; want(p,step,"owner-audit",19101+cs[i],i,pin)
    }
}
BEGIN {
    id[1]=1; id[2]=2; id[3]=8; id[4]=12
    ac[1]=0; ac[2]=1; ac[3]=1; ac[4]=0
    cs[1]=0; cs[2]=1; cs[3]=0; cs[4]=1
    size[1]=143641; size[2]=156056; size[3]=172554; size[4]=184722
}
{
    sub(/\r$/, ""); split(substr(FILENAME,length(root)+2), path, "/"); p=path[1]
    if (p!="fresh" && p!="reopen") { bad("unexpected file " FILENAME); next }
    if (path[2]=="host.log") {
        if (index($0,"HOST_")!=1) next
        n=parse($0); k=w[1]; ms=val("ms")
        if (!n || !number(ms)) { bad(p " malformed host event"); next }
        if (seen_ms[p] && ms+0<last_ms[p]+0) bad(p " host time moved backwards")
        seen_ms[p]=1; last_ms[p]=ms
        if (k=="HOST_PHASE") { if (val("phase")!=p) bad(p " phase mismatch"); hev(p,"PHASE") }
        else if (k=="HOST_DISK") {
            s=val("slot"); d=val("id")
            if (!number(s) || s<1 || s>6 || d !~ /^[0-9]+:[0-9]+$/ || disk[p,s]!="") bad(p " malformed disk event")
            else { disk[p,s]=d; if (disk_seen[p,d]++) bad(p " duplicate disk identity") }
            hev(p,"DISK-" s)
        } else if (k=="HOST_MARK") {
            m=val("name"); if (m!="members" && m!="go" && m!="ac0-cut" && m!="routes-closed" && m!="finish") bad(p " unknown marker")
            hev(p,"MARK-" m)
        } else if (k=="HOST_CUT_REQUEST" || k=="HOST_CUT_CONFIRMED") {
            if (p!="reopen" || val("slot")!="5") bad(p " unexpected cut")
            hev(p,k=="HOST_CUT_REQUEST"?"CUT-REQUEST":"CUT-CONFIRMED")
        } else if (k=="HOST_LAN") {
            if (!number(val("sent")) || val("sent")<1 || val("drops")!="0" || !number(val("retries"))) bad(p " invalid LAN totals")
            hev(p,"LAN")
        } else if (k=="HOST_COMPLETE") { if (val("phase")!=p) bad(p " completion phase mismatch"); hev(p,"COMPLETE") }
        else bad(p " unknown host event " k)
        next
    }
    if (path[2] !~ /^node[1-6]\.log$/) { bad("unexpected file " FILENAME); next }
    s=substr(path[2],5,1)+0
    if (substr($0,1,5)=="DLAB_") {
        n=parse($0); k=w[1]
        if (!n) { bad(p " malformed node event"); next }
        if (k=="DLAB_PROBE") {
            if (s!=1 || n!=12 || val("slot")!="1" || val("phase")!=p || val("boot")!=boot[p,1]) bad(p " malformed probe event")
            else probe[p,++np[p]]=$0
            ev(p,s,"PROBE"); next
        }
        if (val("slot")!=s || val("phase")!=p || !uuid(val("boot"))) { bad(p " node" s " lifecycle mismatch"); next }
        b=val("boot")
        if (k=="DLAB_BOOT") {
            if (boot[p,s]!="" || (("boot " b) in unique)) bad(p " duplicate boot ID")
            boot[p,s]=b; unique["boot " b]=1; ev(p,s,"BOOT")
        } else {
            if (boot[p,s]=="" || boot[p,s]!=b) bad(p " event before matching boot")
            if (k=="DLAB_PIN") {
                v=val("pin"); if (n!=5 || s<3 || member[p,s]!="" || !hex64(v)) bad(p " invalid pin")
                member[p,s]=v; ev(p,s,"PIN")
            } else if (k=="DLAB_READY") {
                v=val("layout"); if (n!=5 || (s>=3 && member[p,s]=="")) bad(p " READY before pin")
                if (!hex64(v) || (layout[p]!="" && layout[p]!=v)) bad(p " invalid layout")
                layout[p]=v; ev(p,s,"READY")
            } else if (k=="DLAB_CHECKED" || k=="DLAB_CLOSED" || k=="DLAB_DEGRADED" || k=="DLAB_DONE") {
                if (n!=4) bad(p " malformed " k); ev(p,s,substr(k,6))
            } else bad(p " unknown node event " k)
        }
        next
    }
    if (substr($0,1,14)=="FORGE_VM_EXIT=") { if ($0!="FORGE_VM_EXIT=0") bad(p " nonzero VM exit"); ev(p,s,"EXIT") }
}
END {
    for (pi=1;pi<=2;pi++) {
        p=pi==1?"fresh":"reopen"; h=0; hw[++h]="PHASE"
        for (s=1;s<=6;s++) hw[++h]="DISK-" s
        hw[++h]="MARK-members"; hw[++h]="MARK-go"
        if (p=="reopen") { hw[++h]="CUT-REQUEST"; hw[++h]="CUT-CONFIRMED"; hw[++h]="MARK-ac0-cut"; hw[++h]="MARK-routes-closed" }
        hw[++h]="MARK-finish"; hw[++h]="LAN"; hw[++h]="COMPLETE"
        if (nh[p]!=h) bad(p " host event count differs")
        for (s=1;s<=h;s++) if (hs[p,s]!=hw[s]) bad(p " host event order differs at " s)
        for (s=1;s<=6;s++) { if (disk[p,s]=="") bad(p " missing disk " s); if (p=="reopen" && disk[p,s]!=disk["fresh",s]) bad("disk identity changed at " s); if (boot[p,s]=="") bad(p " missing boot " s) }
        for (s=3;s<=6;s++) { if (member[p,s]=="") bad(p " missing pin " s); if (member[p,s]!=member["fresh",s]) bad("pin changed at " s); for (t=3;t<s;t++) if (member[p,s]==member[p,t]) bad(p " duplicate pins") }
        if (layout[p]=="" || (p=="reopen" && layout[p]!=layout["fresh"])) bad(p " layout changed")
        for (s=1;s<=6;s++) {
            e=0; want_event[++e]="BOOT"; if (s>=3) want_event[++e]="PIN"; want_event[++e]="READY"
            if (s==1) { count=p=="fresh"?16:12; for (q=1;q<=count;q++) want_event[++e]="PROBE"; want_event[++e]="CHECKED"
                if (p=="reopen") { want_event[++e]="CLOSED"; for (q=1;q<=12;q++) want_event[++e]="PROBE"; want_event[++e]="DEGRADED" }
            } else if (p=="reopen" && s==2) want_event[++e]="CLOSED"
            if (!(p=="reopen" && s==5)) { want_event[++e]="DONE"; want_event[++e]="EXIT" }
            if (ne[p,s]!=e) bad(p " node" s " event count differs")
            for (q=1;q<=e;q++) if (seq[p,s,q]!=want_event[q]) bad(p " node" s " order differs at " q)
            for (q=1;q<=e;q++) delete want_event[q]
        }
    }
    probes("fresh","fresh",0); probes("reopen","reopen",0); probes("reopen","down",1)
    if (np["fresh"]!=nw["fresh"] || np["reopen"]!=nw["reopen"]) bad("probe sequence incomplete or extra")
    if (failed) exit 1
    print "FORGE_DISPOSABLE_GUEST_VERIFY_PASS " root
}
' "$lab/fresh/host.log" "$lab/fresh/node1.log" "$lab/fresh/node2.log" "$lab/fresh/node3.log" "$lab/fresh/node4.log" "$lab/fresh/node5.log" "$lab/fresh/node6.log" \
  "$lab/reopen/host.log" "$lab/reopen/node1.log" "$lab/reopen/node2.log" "$lab/reopen/node3.log" "$lab/reopen/node4.log" "$lab/reopen/node5.log" "$lab/reopen/node6.log"
