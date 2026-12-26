#!/bin/sh
# Check the completed compact JSONL from quorum-growth-probe outage 19000 19001.
set -eu
export LC_ALL=C

if { [ "$#" -ne 1 ] && { [ "$#" -ne 2 ] || [ "$2" != pooled ]; }; } ||
    [ ! -f "$1" ] || [ ! -r "$1" ]; then
    printf '%s\n' 'usage: sh outage-evidence.sh READABLE_RECEIPT_FILE [pooled]' >&2
    exit 2
fi

pooled=0
if [ "$#" -eq 2 ]; then pooled=1; fi

# Cap both reads even if a caller supplies a large file. The byte count also
# makes awk reject an unterminated final line.
limit=32768
bytes=$(head -c "$((limit + 1))" <"$1" | wc -c)
if [ "$bytes" -gt "$limit" ]; then
    printf '%s\n' 'outage receipt exceeds 32768 bytes' >&2
    exit 1
fi

head -c "$((limit + 1))" <"$1" | awk -v bytes="$bytes" -v pooled="$pooled" '
    function fail(message) {
        printf "outage receipt row %d: %s\n", NR, message > "/dev/stderr"
        failed = 1
        exit 1
    }

    # This fixed schema uses compact objects with unescaped ASCII strings,
    # decimal integers, pairs of integers, and one true success flag.
    function parse(line,    key, token, tail) {
        for (key in field) delete field[key]
        fields = 0
        if (substr(line, 1, 1) != "{" || substr(line, length(line), 1) != "}")
            fail("expected compact JSON object")
        tail = substr(line, 2, length(line) - 2)
        while (tail != "") {
            if (!match(tail, /^"[a-z0-9_]+":/)) fail("invalid field name")
            key = substr(tail, 2, RLENGTH - 3)
            tail = substr(tail, RLENGTH + 1)
            if (key in field) fail("duplicate field " key)
            if (!match(tail, /^("[a-z0-9_-]+"|0|[1-9][0-9]*|\[[0-9]+,[0-9]+\]|true)/))
                fail("invalid field value " key)
            token = substr(tail, 1, RLENGTH)
            tail = substr(tail, RLENGTH + 1)
            field[key] = token
            fields++
            if (tail == "") break
            if (substr(tail, 1, 1) != "," || length(tail) == 1)
                fail("invalid field separator")
            tail = substr(tail, 2)
        }
    }

    function expect(key, wanted) {
        if (!(key in field) || field[key] != wanted) fail("wrong " key)
    }

    function number(key,    value) {
        value = field[key]
        if (length(value) > 9 || value !~ /^(0|[1-9][0-9]*)$/)
            fail("invalid integer " key)
        return value + 0
    }

    function step(    id, lane, phase, stamp) {
        id = number("id")
        if (id < 256 || id > 263) fail("ID outside the cohort")
        lane = id % 2
        if (id != next_id[lane]) fail("ID out of order in its lane")
        phase = progress[lane] + 1
        expect("event", event[phase])
        if (fields != width[phase]) fail("unexpected event field count")
        expect("write_port", 19000 + (pooled ? 0 : lane))
        expect("read_port", pooled ? 19000 : 19001 - lane)
        expect("expected_group", (id < 262 ? 1 : 0))
        expect("size_bytes", 131072)
        expect("sha256", "\"" blob[id] "\"")
        expect("action_sha256", "\"" action[id] "\"")

        if (phase == 1) {
            stamp = began[id] = number("begin_us")
        } else {
            if (number("begin_us") != began[id]) fail("begin timestamp changed")
            if (phase == 2) {
                starts[id] = number("write_start_us")
                stamp = cas[id] = number("cas_ack_us")
                if (began[id] > starts[id] || starts[id] > cas[id])
                    fail("CAS acknowledgement precedes dispatch")
            } else {
                if (number("write_start_us") != starts[id] || number("cas_ack_us") != cas[id])
                    fail("CAS timestamps changed")
                if (phase == 3) {
                    stamp = actions[id] = number("action_ack_us")
                    if (cas[id] > actions[id]) fail("action acknowledgement precedes CAS acknowledgement")
                } else {
                    if (number("action_ack_us") != actions[id]) fail("action timestamp changed")
                    stamp = number("verified_us")
                    if (actions[id] > stamp) fail("readback precedes action acknowledgement")
                    complete++
                    next_id[lane] += 2
                }
            }
        }
        if (stamp < last_event) fail("event timestamp goes backwards")
        last_event = stamp
        progress[lane] = phase % 4
    }

    function summary(    start, end, span) {
        if (complete != 8 || next_id[0] != 264 || next_id[1] != 265)
            fail("incomplete outage lanes")
        if (fields != 18) fail("unexpected summary field count")
        expect("event", "\"summary\"")
        expect("passed", "true")
        expect("first", 256)
        expect("count", 8)
        expect("ports", pooled ? "[19000,19000]" : "[19000,19001]")
        expect("weights", "[1,1]")
        expect("group_counts", "[2,6]")
        expect("cas_acknowledged", 8)
        expect("actions_acknowledged", 8)
        expect("verified_items", 8)
        expect("verified_routes", 8)
        expect("verified_bytes", 1048576)
        expect("first_write_start_us", "[" starts[256] "," starts[257] "]")
        expect("first_cas_ack_us", "[" cas[256] "," cas[257] "]")
        if (number("elapsed_us") < last_event) fail("summary predates the final readback")

        start = (starts[256] > starts[257] ? starts[256] : starts[257])
        end = (cas[256] < cas[257] ? cas[256] : cas[257])
        span = end - start
        overlap = number("first_write_overlap_us")
        # The producer measures the duration before truncating to microseconds.
        # Subtracting separately truncated endpoints can add one microsecond.
        if (overlap <= 0 || overlap > span || overlap < span - 1)
            fail("summary does not prove positive first-write overlap")
    }

    BEGIN {
        next_id[0] = 256
        next_id[1] = 257
        event[1] = "\"outage_begin\"";      width[1] = 11
        event[2] = "\"outage_cas_ack\"";    width[2] = 13
        event[3] = "\"outage_action_ack\""; width[3] = 14
        event[4] = "\"outage_verified\"";   width[4] = 15
        # guest-load-v1 blob and outage action vectors for IDs 256 through 263.
        blob[256] = "45f2a87ec942aed73678caca327402cfc9674989df3abd1fa6dcb02abf376cd3"
        blob[257] = "c9314b1e2f0a13348f9675b4aed0b384094c56f68e61a37dd9d2574272be1227"
        blob[258] = "e3f2408a335014f5fedb5a48a142ac555dd5a31c3c2c5ea9d9d9e00fa2316eee"
        blob[259] = "e950c6089665acf1f65ec77e5ea3718b252f294cd14511f9aea1d422a69c6157"
        blob[260] = "b1729ece51b2ff46d6284e00e66f130d16dfcd83662b39e097d130813c402621"
        blob[261] = "70264fd68ecceef4a6279a9f6b2674833e120f3c4ceae514d724b5fd818d060e"
        blob[262] = "49d9f86c97f3e6b060a43908470d6c74b93e7bddad1859b796be274f16bf4fbe"
        blob[263] = "a4cfd219936e9cc1d951f8c0eae0a9edc43fc3a53c42d8ed1575a0e27f1b58b9"
        action[256] = "da991fb581ff807aba2a78807e63592a41794d0a56eb096c143ce5362430da3e"
        action[257] = "fbe273539d391044385ee34851592569cf025ba915f506242d99d3d6ef2b105d"
        action[258] = "de6a54c02565a33311fbecf0e6ecdd151f2d6703485ffcc500457795bf802197"
        action[259] = "d50a8a0b0648664a76c60a7020d97bfc1230f4e46b994b20c4ac24134d89ca58"
        action[260] = "b7c4768cf34ddff7939df502c4ccb642263c0ebc711d7c605806a13a62e89795"
        action[261] = "1f1130d5687051dc2bcd3e431017838f1ae0267171bfc2f66109ee2c4055c397"
        action[262] = "476bca135f5b879ad5aa612cebd82fb4005862b7303c7aec274b7756fa12a9be"
        action[263] = "8d8674d666f2eeb604a896955ed774b735546c65f8cd1b5385b0fa7d34d3004f"
    }

    {
        if (NR > 33 || length($0) > 1024) fail("extra row or oversized row")
        seen_bytes += length($0) + 1
        parse($0)
        expect("schema", "\"forge-quorum-growth-probe-v1\"")
        expect("mode", "\"outage\"")
        if (NR == 33) summary()
        else step()
    }

    END {
        if (failed) exit 1
        if (NR != 33 || seen_bytes != bytes + 0)
            fail("expected exactly 33 newline-terminated rows")
        printf "outage evidence verified: items=8 first_write_overlap_us=%d\n", overlap
    }
'
