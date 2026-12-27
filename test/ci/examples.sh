# Sourced by the two Linux suites and their offline fixture (Bash, pipefail).
# The guest suite owns these targets, including both feature variants of
# quorum-growth-probe and the filtered default-feature guest-load check.
guest_lab_examples=(guest-load guest-k3s disk-reopen disk-deltas build-pair disk-receipts
    pressure-reopen guest-usage guest-summary guest-cost guest-cost-replay
    guest-expansion-cost pod-traffic)
guest_quorum_examples=(quorum-load quorum-pressure quorum-probe quorum-audit
    quorum-guests quorum-drill quorum-growth-probe)
growth_example=growth-trials
example_ci=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)

# Cargo metadata omits harness=false. Such a test would execute the
# application main, even when the artifact reports profile.test=true.
check_example_harnesses() {
    cargo run --quiet --locked --offline --manifest-path "$example_ci/example-guard/Cargo.toml" \
        --target-dir "$example_ci/example-guard/target" -- "$1"
}

# Use Cargo's inventory and the default shards' target validation.
service_inventory() {
    cargo metadata --locked --offline --no-deps --format-version 1 |
        jq -er --arg manifest "$(pwd -P)/Cargo.toml" -f "$example_ci/service-targets.jq"
}

# Only test=true examples execute in default shards. Avoid building the
# manifest guard on all ten runners when they only build examples.
automatic_examples() {
    jq -Rn '[inputs | split("\t")] | any(.[0] == "example" and .[2] == "true")'
}

example_plan() {
    check_example_harnesses Cargo.toml || return 1
    service_inventory |
        jq -Rner --args '
            $ARGS.positional as $guest |
            [inputs | split("\t") | select(.[0] == "example")] as $examples |
            [$examples[][1]] as $names |
            if ($guest | unique | length) != ($guest | length) or
               ($names | unique | length) != ($names | length)
            then error("duplicate example assignment") else . end |
            [$examples[] | select(.[2] == "false") | .[1]] as $ordinary |
            ($guest - $ordinary) as $invalid |
            if ($invalid | length) > 0 then error("missing or automatic guest example: \($invalid)")
            elif ($ordinary - $guest | length) == 0 then error("empty default example plan")
            else ($ordinary - $guest | sort[]) end
        ' "${guest_lab_examples[@]}" "${guest_quorum_examples[@]}" "$growth_example"
}

# Cargo options precede --, followed by literal target names.
test_examples() {
    local -a args=(test --locked --offline)
    local name
    while [[ $1 != -- ]]; do args+=("$1"); shift; done
    shift
    (( $# > 0 )) || return 2
    for name; do args+=(--example "$name"); done
    cargo "${args[@]}"
}

run_default_examples() {
    local plan name
    local -a names=()
    # Finish validation before dispatch. A failed pipeline must never
    # leave a partial list or turn into an unfiltered cargo test.
    plan=$(example_plan) || return 1
    [[ -n $plan ]] || return 1
    while IFS= read -r name; do names+=("$name"); done <<< "$plan"
    test_examples -- "${names[@]}"
}
