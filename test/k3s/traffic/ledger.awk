# Read compact forge-pod-traffic-v1 JSONL from the lab's own binary.
# Witness mode is safe to retry on a still-growing or partial transcript.
# Final mode reconciles the acknowledgement set and emits a CSV manifest.
function bad(message) {
    print "Invalid traffic ledger: " message > "/dev/stderr"
    failed = 1
    exit 1
}
function natural(key,    value, prefix) {
    prefix = "\"" key "\":"
    if (!index($0, prefix))
        bad("missing " key)
    value = substr($0, index($0, prefix) + length(prefix))
    sub(/[,}].*$/, "", value)
    if (value !~ /^(0|[1-9][0-9]*)$/ || length(value) > 10)
        bad("invalid " key)
    return value + 0
}
function digest(    value) {
    value = $0
    sub(/^.*"sha256":"/, "", value)
    sub(/".*$/, "", value)
    if (length(value) != 64 || value ~ /[^0-9a-f]/)
        bad("invalid digest")
    return value
}
{
    if (NR > 1200 || length($0) > 8192 || $0 !~ /^\{.*\}$/ ||
        !index($0, "\"schema\":\"forge-pod-traffic-v1\""))
        bad("invalid record envelope")
    now = natural("t_us")
    if (now < prior || summary)
        bad("misordered record")
    prior = now
}
/"event":"ready"/ {
    if (ready++ || natural("port") != 19000 || natural("seed_objects") != 32 ||
        natural("first_write") != first || natural("max_writes") != 128)
        bad("wrong ready record")
}
/"event":"attempt"/ && /"phase":"traffic"/ && /"op":"seed_read"/ {
    seed = natural("index")
    if ($0 ~ /"outcome":"ok"/ && NR > fence && seed == 0) {
        half = 1
        sweep = 0
    } else if ($0 ~ /"outcome":"ok"/ && NR > fence && seed == 16 && half) {
        sweep = 1
        half = 0
    } else {
        half = sweep = 0
    }
}
/"event":"write_begin"/ {
    item = natural("index")
    if (item != first + begins || begins >= 128 || !ready)
        bad("unexpected write index or attempt count")
    hashes[item] = digest()
    begins++
    if (NR > fence && sweep)
        fenced[item] = 1
    half = sweep = 0
}
/"event":"unacknowledged"/ {
    item = natural("index")
    if (!(item in hashes) || hashes[item] != digest() || terminal[item]++)
        bad("unexpected unknown write")
    uncertain++
}
/"event":"ack"/ {
    item = natural("index")
    if (!(item in hashes) || hashes[item] != digest() || terminal[item]++ || natural("bytes") != 131072)
        bad("unexpected acknowledgement")
    ack[item] = hashes[item]
    acknowledged++
    if (item in fenced)
        down_ack++
}
/"event":"readback"/ {
    item = natural("index")
    if (!(item in ack) || read_back[item]++)
        bad("unexpected readback")
    readbacks++
    if (item in fenced)
        witness = item
}
/"event":"summary"/ {
    summary = 1
    if ($0 !~ /"passed":true[,}]/ || $0 !~ /"stop":"marker"[,}]/ ||
        natural("writes_attempted") != begins || natural("writes_unacknowledged") != uncertain ||
        natural("writes_acknowledged") != acknowledged || begins != acknowledged + uncertain ||
        natural("writes_read_back_in_traffic") != readbacks ||
        natural("writes_verified_in_final_audit") != acknowledged)
        bad("incomplete final audit or stop")
}
END {
    if (failed)
        exit 1
    if (!ready || !witness)
        bad("no exact read sweep, acknowledgement and readback after the fence")
    if (mode == "witness") {
        print witness
        exit 0
    }
    if (mode != "final" || !summary)
        bad("missing successful final summary")
    print begins "," acknowledged "," down_ack "," uncertain
    for (item = first; item < first + begins; item++)
        if (item in ack)
            print item "," ack[item]
}
