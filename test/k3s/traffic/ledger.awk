# Read compact forge-pod-traffic-v1 JSONL from the lab's own binary.
# Witness mode is safe to retry on a still-growing or partial transcript.
# Final mode reconciles the acknowledgement set and emits a CSV manifest.
function bad(message) {
    print "Invalid traffic ledger: " message > "/dev/stderr"
    failed = 1
    exit 1
}
function field(key,    pattern, rest, value) {
    pattern = "[{,][[:space:]]*\"" key "\"[[:space:]]*:[[:space:]]*"
    if (!match($0, pattern))
        bad("missing " key)
    rest = substr($0, RSTART + RLENGTH)
    if (rest ~ pattern)
        bad("duplicate " key)
    value = rest
    sub(/[,}].*$/, "", value)
    return value
}
function word(key,    value) {
    value = field(key)
    if (value !~ /^"[a-z0-9_-]+"$/)
        bad("invalid " key)
    return substr(value, 2, length(value)-2)
}
function natural(key,    value) {
    value = field(key)
    if (value !~ /^(0|[1-9][0-9]*)$/ || length(value) > 10)
        bad("invalid " key)
    return value + 0
}
function digest(    value) {
    value = word("sha256")
    if (length(value) != 64 || value ~ /[^0-9a-f]/)
        bad("invalid digest")
    return value
}
function audit_attempt(op, outcome,    expected) {
    if (!stopped || outcome != "ok")
        bad("unsuccessful or premature audit attempt")
    if (audit_steps == 0) {
        if (op != "connect" || field("index") != "null")
            bad("audit must connect on a fresh channel")
    } else if (audit_steps <= 2) {
        if (op != "audit_seed" || natural("index") != 16*(audit_steps-1))
            bad("audit seed batches are incomplete or reordered")
    } else {
        expected = 1 + 16*(audit_steps-3)
        if (op != "audit_ack" || expected > acknowledged || natural("index") != ack_ids[expected])
            bad("audit acknowledgement batches are incomplete or reordered")
    }
    audit_steps++
}
{
    if (NR > 1200 || length($0) > 8192 || index($0, "\\") || $0 !~ /^\{.*\}$/ ||
        word("schema") != "forge-pod-traffic-v1")
        bad("invalid record envelope")
    now = natural("t_us")
    if (now < prior || summary)
        bad("misordered record")
    prior = now
    event = word("event")
    if (next_event && event != next_event)
        bad("expected immediate " next_event " after matching traffic attempt")
    if (stopped && event != "attempt" && event != "summary")
        bad("unexpected event after traffic stopped")
}
event == "ready" {
    if (ready++ || natural("port") != 19000 || natural("seed_objects") != 32 ||
        natural("first_write") != first || natural("max_writes") != 128)
        bad("wrong ready record")
}
event == "attempt" {
    phase = word("phase")
    op = word("op")
    outcome = word("outcome")
    if ((outcome == "ok" || outcome == "late") && field("grpc_code") != "null")
        bad("successful attempt has an error code")
    if (phase == "audit") {
        audit_attempt(op, outcome)
        next
    }
    if (phase == "startup" && !ready && !stopped && (op == "connect" || op == "seed_read") && outcome == "ok")
        next
    if (phase != "traffic" || !ready || stopped)
        bad("unexpected attempt phase")
    if (outcome !~ /^(ok|late|deadline|transport|pressure)$/)
        bad("unrecoverable or unknown attempt outcome")
    if (outcome == "late" && op != "write")
        bad("unexpected late outcome")
    if (next_event == "attempt" && op != "write")
        bad("expected write attempt immediately after dispatch")
    if (op == "seed_read") {
        seed = natural("index")
        if (seed != 0 && seed != 16)
            bad("unexpected seed index")
        sweep = outcome == "ok" && seed == 16 && half && NR == half+1
        fenced_sweep = sweep && half > fence
        half = outcome == "ok" && seed == 0 ? NR : 0
    } else if (op == "write") {
        if (next_event != "attempt" || natural("index") != writing)
            bad("attempt for the wrong write")
        write_outcome = outcome
        next_event = outcome == "ok" || outcome == "late" ? "ack" : "unacknowledged"
    } else if (op == "readback") {
        if (!pending_read || natural("index") != pending_read)
            bad("attempt for the wrong readback")
        if (outcome == "ok")
            next_event = "readback"
        else
            half = sweep = fenced_sweep = 0
    } else if (op == "connect") {
        half = sweep = fenced_sweep = 0
    } else
        bad("unknown traffic operation")
}
event == "write_begin" {
    item = natural("index")
    if (item != first + begins || begins >= 128 || !ready || pending_read || !sweep)
        bad("unexpected write index, pending readback or missing seed sweep")
    hashes[item] = digest()
    begins++
    writing = item
    next_event = "attempt"
    if (NR > fence && fenced_sweep)
        fenced[item] = 1
    half = sweep = fenced_sweep = 0
}
event == "unacknowledged" || event == "ack" {
    item = natural("index")
    if (next_event != event || item != writing || hashes[item] != digest())
        bad("write receipt does not match its attempt")
    next_event = writing = 0
    if (event == "unacknowledged") {
        if (word("outcome") != write_outcome)
            bad("unacknowledged outcome disagrees with its attempt")
        uncertain++
    } else {
        if (natural("bytes") != 131072)
            bad("incorrect acknowledged size")
        ack[item] = hashes[item]
        ack_ids[++acknowledged] = item
        pending_read = item
        if (item in fenced)
            down_ack++
        if (write_outcome == "ok")
            timely[item] = 1
    }
}
event == "readback" {
    item = natural("index")
    if (next_event != "readback" || item != pending_read)
        bad("readback does not immediately follow successful matching RPC")
    pending_read = next_event = 0
    readbacks++
    if (item in fenced && item in timely)
        witness = item
}
event == "traffic_stopped" {
    if (!ready || word("reason") != "marker")
        bad("missing stop-marker boundary")
    stopped = 1
}
event == "summary" {
    summary = 1
    if (!stopped || audit_steps != 3 + int((acknowledged+15)/16) ||
        field("passed") != "true" || word("stop") != "marker" ||
        natural("writes_attempted") != begins || natural("writes_unacknowledged") != uncertain ||
        natural("writes_acknowledged") != acknowledged || begins != acknowledged + uncertain ||
        natural("writes_read_back_in_traffic") != readbacks ||
        natural("writes_verified_in_final_audit") != acknowledged)
        bad("incomplete final audit or stop")
}
event !~ /^(ready|attempt|write_begin|ack|unacknowledged|readback|read_recovered|traffic_stopped|summary)$/ {
    bad("unknown event")
}
END {
    if (failed)
        exit 1
    if (!ready || !witness)
        bad("no exact read sweep, timely acknowledgement and matching readback after the fence")
    if (mode == "witness") {
        print witness
        exit 0
    }
    if (mode != "final" || !summary || next_event)
        bad("missing successful final summary")
    printf "%d,%d,%d,%d\n", begins, acknowledged, down_ack, uncertain
    for (item = first; item < first + begins; item++)
        if (item in ack)
            print item "," ack[item]
}
