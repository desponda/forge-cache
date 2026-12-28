# Sourced by run.sh only in the independent client guest.
bazel_batch() {
    mode=$1 first=$2 second=$3
    remaining=$((boot_deadline - $(seconds)))
    [ "$remaining" -gt 0 ] || fail 'no time for Bazel client'
    if [ "$remaining" -gt 100 ]; then remaining=100; fi
    requested=$mode
    [ "$bazel" != 2 ] || requested=live-$mode
    timeout -k 3 "$remaining" sh /host/bootstrap.sh "$requested" >"$out/batch" ||
        fail "Bazel $mode failed"
    expected="mode=$mode first=$first second=$second"
    if [ "$bazel" = 2 ]; then
        result=$(cat "$out/batch")
        case "$result" in
            "BAZEL_BATCH $expected refused="*) expected=${result#BAZEL_BATCH } ;;
            *) fail "unexpected live Bazel counts for $mode" ;;
        esac
    else
        printf 'BAZEL_BATCH %s\n' "$expected" | cmp -s - "$out/batch" ||
            fail "unexpected Bazel counts for $mode"
    fi
    alive
    emit BAZEL " $expected"
}

run_client() {
    emit READY " layout=$layout_sha"
    wait_marker go
    if [ "$bazel" = 2 ]; then
        if [ "$phase" = steady ]; then generation=2; else generation=0; fi
        wait_marker "verified-$generation"
    fi
    case "$phase" in
        fresh)    bazel_batch seed   2,0 0,2 ;;
        reopen)   bazel_batch warm   0,2 0,2 ;;
        restored) bazel_batch return 0,2 0,2 ;;
        steady)   bazel_batch steady 0,2 0,2; bazel_batch middle-steady 0,1 0,1 ;;
        *) fail 'unsupported Bazel phase' ;;
    esac
    emit CHECKED
    if [ "$phase" = reopen ]; then
        wait_marker cas0-cut
        wait_marker routes-closed
        bazel_batch down 1,1 1,1
        emit DEGRADED
    elif [ "$bazel" = 2 ] && [ "$phase" = restored ]; then
        wait_marker mixed-1
        bazel_batch middle 1,0 0,1
        wait_marker mixed-2
        bazel_batch grown 0,2 0,2
        bazel_batch carry 0,1 0,1
    fi
    wait_marker finish
    clean || fail 'Bazel guest shutdown failed'
    emit DONE
}
