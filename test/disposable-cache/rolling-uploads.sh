# The upload-enabled outage phases for rolling.sh. Only the failed
# owner's bulk transfer may produce a warning.
rolling_upload_warnings() {
    local stdout=$1 stderr=$2 bytes log=$run/loss-upload.bazel.log
    bytes=$(wc -c <"$stdout") || return 1
    ((bytes <= 65536)) || return 1
    bytes=$(wc -c <"$stderr") || return 1
    ((bytes <= 65536)) || return 1
    {
        cat -- "$stdout" || return 1
        printf '\n'
        cat -- "$stderr" || return 1
    } >"$log"
    # Use the existing Bazel 7.6.1 bulk-transfer diagnostic contract. It
    # requires the exact affected output and rejects digests on live slots.
    check_refused_uploads "$log" || return 1
    # Bazel may omit the cause. If it prints a gRPC cause, require owner
    # unavailability. Also reject explicit integrity and protocol errors
    # even when Bazel puts them on a separate line from the bulk warning.
    awk '
        /io\.grpc\.Status(Runtime)?Exception:/ &&
            $0 !~ /io\.grpc\.Status(Runtime)?Exception: UNAVAILABLE([ :]|$)/ { bad=1 }
        {
            lower = tolower($0)
            if (lower ~ /(^|[[:space:]:])(data_loss|deadline_exceeded|resource_exhausted|permission_denied|unauthenticated|invalid_argument|failed_precondition|unimplemented|internal)([[:space:]:]|$)/ ||
                lower ~ /wrong (owner|member|replica)|digest mismatch|corrupt (blob|payload)|checksum mismatch|invalid (owner|replica) (frame|reply)/)
                bad=1
        }
        END { exit (bad != 0) }
    ' "$log"
}

rolling_upload_loss() {
    local retired=$owner_home/${actors[2]} pid=${jobs[2]} lost_exit=0 deadline
    phase=owner-loss
    still_live 0 1 2 3 4 5 6 7
    same_child "$pid" "${births[2]}" || fail 'fixture owner identity changed'
    kill -KILL "$pid" || fail 'could not kill the fixture CAS owner'
    deadline=$((SECONDS + 12))
    while kill -0 "$pid" 2>/dev/null && ((SECONDS < deadline)); do sleep .1; done
    if kill -0 "$pid" 2>/dev/null; then fail 'killed CAS owner did not exit'; fi
    wait "$pid" || lost_exit=$?
    unset 'jobs[2]'
    [[ $lost_exit == 137 ]] || fail "expected SIGKILL exit for fixture CAS, received $lost_exit"
    closed "$((base + 2))"
    rolling_traffic_checkpoint outage
    printf 'slot=0 port=%d exit=137\n' "$((base + 2))" >"$run/loss.exit"

    # Keep the retired store intact and outside the new owner's directory.
    # Capture the source files separately from the build outputs.
    sha256sum -- "$retired/payload.v1.seg" "$retired/index.v1.redb" \
        "$workspace/BUILD.bazel" "$workspace/WORKSPACE" "$workspace/"*.txt \
        >"$run/loss-immutable.sha256"
    build loss-healthy 1 --noremote_upload_local_results 1 0 healthy
    build loss-upload 1 --remote_upload_local_results 1 1
    cmp -s -- "$run/seed.outputs.tsv" "$run/loss-upload.outputs.tsv" ||
        fail 'outage upload changed the output evidence'
    closed "$((base + 2))"
    still_live 0 1 3 4 5 6 7
}

rolling_upload_warm() {
    # Read through the other edge before any restart. Probe each edge after
    # this in the parent drill's existing cold reopen.
    build warm-live 1 --noremote_upload_local_results 2 0
    cmp -s -- "$run/seed.outputs.tsv" "$run/warm-live.outputs.tsv" ||
        fail 'live warm read changed the output evidence'
    sha256sum -c -- "$run/loss-immutable.sha256" >"$run/loss-immutable.check"
    closed "$((base + 2))"
    still_live 0 1 3 4 5 6 7 8
}
