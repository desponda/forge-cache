# Validate the compact split-22 receipt and derive its nearest-rank times.
function take(key, pattern, token, value) {
    pattern = "\"" key "\":\"" "[a-f0-9]+" "\""
    if (!match(receipt, pattern)) exit 1
    token = substr(receipt, RSTART, RLENGTH)
    value = substr(token, length(key) + 5, length(token) - length(key) - 5)
    if (length(value) != 64) exit 1
    sub(pattern, "\"" key "\":DIGEST", receipt)
    return value
}
function ns(key, pattern, value) {
    pattern = "\"" key "\":[1-9][0-9]*"
    if (!match(receipt, pattern)) exit 1
    value = substr(receipt, RSTART + length(key) + 3, RLENGTH - length(key) - 3)
    if (value + 0 > 72000000000) exit 1
    sub(pattern, "\"" key "\":NS", receipt)
    return value + 0
}
{
    if (NR != 1 || length($0) > 32768) exit 1
    receipt = $0
    action = take("action_sha256")
    result = take("action_result_sha256")
    first = ns("first_hit_rpc_ns")
    p50 = ns("p50")
    p95 = ns("p95")
    p99 = ns("p99")
    prefix = "\"samples_ns_sorted\":["
    pattern = "\"samples_ns_sorted\":\\[[0-9,]+\\]"
    if (!match(receipt, pattern)) exit 1
    samples = substr(receipt, RSTART + length(prefix), RLENGTH - length(prefix) - 1)
    if (split(samples, sample, ",") != 32) exit 1
    for (i = 1; i <= 32; i++) {
        # The absolute workload timeout bounds these integers well below 2^53.
        if (sample[i] !~ /^[1-9][0-9]*$/ || sample[i] + 0 > 72000000000 ||
            (i > 1 && sample[i] + 0 < sample[i-1] + 0)) exit 1
    }
    if (p50 != sample[16] + 0 || p95 != sample[31] + 0 || p99 != sample[32] + 0) exit 1
    sub(pattern, "\"samples_ns_sorted\":SAMPLES", receipt)
    expected = "{\"cells\":[{\"action_sha256\":DIGEST,\"distinct_dependencies\":22,"
    expected = expected "\"logical_dependency_bytes\":90112,\"references\":24,"
    expected = expected "\"rpc_ns\":{\"p50\":NS,\"p95\":NS,\"p99\":NS},"
    expected = expected "\"samples_ns_sorted\":SAMPLES,\"successful_timed_calls\":32,\"warm_calls\":4}],"
    expected = expected "\"exact_cas_readback_on_both\":true,\"missing_action_on_both\":true,"
    expected = expected "\"missing_dependency_update\":\"FAILED_PRECONDITION\",\"passed\":true,"
    expected = expected "\"payload_bytes\":4096,\"ports\":[19000,19001],\"published_actions\":1,"
    expected = expected "\"schema\":\"forge-quorum-action-hits-v1\",\"seeded_objects\":22,"
    expected = expected "\"split_22\":{\"action_result_sha256\":DIGEST,\"dependencies_by_group\":[17,5],"
    expected = expected "\"first_hit_rpc_ns\":NS}}"
    if (receipt != expected) exit 1
    printf "action_sha256=%s action_result_sha256=%s\n", action, result
    printf "first_hit_ns=%.0f p50_ns=%.0f p95_ns=%.0f p99_ns=%.0f\n", first, sample[16], sample[31], sample[32]
}
END { if (NR != 1) exit 1 }
