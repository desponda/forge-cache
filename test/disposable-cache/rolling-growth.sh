# Sourced only by rolling.sh --with-growth. Actors 4 and 5 start as spare
# endpoints and become CAS slots 2 and 3 in successive active rosters.
rolling_growth_fixture() {
    # In a two-owner map only affected-a should use the removed slot.
    printf '%s\n' 'forge disposable Bazel v1 healthy-a 0' >"$workspace/healthy-a.txt"
    cat >"$run/expected.tsv" <<'ROWS'
0 39 70396d7671bc70903b88489ab4c319053aa5cd825f8dec81831ecd1f2c68e19b affected-a
1 40 bd26d4bdf09b24692c0861a7eb40561ecb588ca9bd4d15e068a1cb050173a0fd affected-b
1 38 d9fbcac6baf32ce7ac397b3a613730d17b588e8cb3e44ed16098673d4804c0e9 healthy-a
1 38 df3f4959d435c5eac29ecc1d71ca7ea3fc9692876b9d77db811f53322e4c70a3 healthy-b
ROWS
    # Both new digests are on slot 2 after the first append and move to
    # slot 3 on the second. They are built only at the three-owner head.
    printf '%s\n' 'forge disposable rolling middle 0' >"$workspace/middle-a.txt"
    printf '%s\n' 'forge disposable rolling middle 1' >"$workspace/middle-b.txt"
    cat >"$run/expected-middle.tsv" <<'ROWS'
2 34 de09dd6d305f2be108c2cccd02dbc8c47188c8b577a6358ecdfceb7131d95f71 middle-a
2 34 5ef804ac9722389a77d24724c4998e4938790a3d5ac72f186eea60e6c0dc84ec middle-b
ROWS
    cat >>"$workspace/BUILD.bazel" <<'RULE'

genrule(
    name = "middle",
    srcs = ["middle-a.txt", "middle-b.txt"],
    outs = ["middle-a.bin", "middle-b.bin"],
    cmd = "cp $(location middle-a.txt) $(location middle-a.bin) && " +
          "cp $(location middle-b.txt) $(location middle-b.bin)",
)
RULE
    local slot size sha name
    while read -r slot size sha name; do
        check_bytes "$workspace/$name.txt" "$size" "$sha" || fail "invalid growth input $name"
        if [[ $name != middle-* ]]; then
            ((16#${sha:0:2} % 2 == slot)) || fail "wrong initial CAS slot for $name"
        fi
    done < <(cat -- "$run/expected.tsv" "$run/expected-middle.tsv")
    sha256sum -- "$workspace/BUILD.bazel" "$workspace/WORKSPACE" "$workspace/"*.txt >"$run/growth-inputs.sha256"
}

rolling_growth_roster() {
    local label=$1 expected edge
    shift
    printf -v expected ',"%s"' "$@"
    for edge in 0 1; do
        grep -Fq "\"cas\":[${expected:1}]" "$run/$label-$edge.out" ||
            fail "$label-$edge reported an unexpected CAS roster"
    done
}

rolling_growth_run() {
    local prior=replaced generation=1 parent=$head next slot edge count label
    local -a roster=("$(member 8)" "$(member 3)") proposal
    rolling_growth_roster genesis "$(member 2)" "$(member 3)"
    rolling_growth_roster replaced "${roster[@]}"
    for slot in 4 5; do
        generation=$((generation + 1))
        count=$((generation + 1))
        label=grow-$count
        phase=$label
        prepare "$slot"
        start_cas "$slot"
        roster+=("$(member "$slot")")
        proposal=("$(member "$slot")" "$run/$prior-0.out" "$run/$prior-1.out")
        operator "$label-prepared-0" disposable-live-prepare "$layout" "${roots[0]}" "$parent" "${proposal[@]}"
        next=$(report_head "$label-prepared-0" 0 prepared "$generation")
        operator "$label-prepared-1" disposable-live-prepare "$layout" "${roots[1]}" "$parent" "${proposal[@]}" \
            "$run/$label-prepared-0.out"
        [[ $next != "$parent" && $(report_head "$label-prepared-1" 1 prepared "$generation") == "$next" ]] ||
            fail "$label prepared heads disagree"
        rolling_growth_roster "$label-prepared" "${roster[@]}"
        for edge in 0 1; do
            [[ $(field "$run/$label-prepared-$edge.out" parent_sha256) == "\"$parent\"" &&
                $(field "$run/$label-prepared-$edge.out" change) == '"append"' ]] ||
                fail "$label prepared report has an unexpected predecessor or operation"
        done
        for edge in 0 1; do
            operator "$label-active-$edge" disposable-live-activate "$layout" "${roots[edge]}" "$next" \
                "$run/$label-prepared-0.out" "$run/$label-prepared-1.out"
            [[ $(report_head "$label-active-$edge" "$edge" active "$generation") == "$next" ]] ||
                fail "$label activation reported another head"
        done
        observe_active "$label" "$generation" "$next"
        rolling_growth_roster "$label" "${roster[@]}"
        build "$label-a" 0 --noremote_upload_local_results 2 0
        build "$label-b" 1 --noremote_upload_local_results 2 0
        still_live 0 1 3 6 7 8 4
        if ((count == 4)); then still_live 5; fi
        closed "$((base + 2))"
        if ((count == 3)); then
            build middle-seed 0 --remote_upload_local_results 0 1 middle
            build middle-warm 1 --noremote_upload_local_results 1 0 middle
        fi
        parent=$next prior=$label
    done

    phase=growth-reopen
    stop_jobs 0 1 && stop_jobs 3 4 5 6 7 8 || fail 'growth services did not stop cleanly'
    for slot in 3 4 5 8; do start_cas "$slot"; done
    for slot in 6 7; do
        start "$slot" "$forge" disposable-actions "$layout" "$((base + slot))" "$(actor_dir "$slot")"
    done
    start_edges
    observe_active growth-reopened "$generation" "$parent"
    rolling_growth_roster growth-reopened "${roster[@]}"
    build reopen-a 0 --noremote_upload_local_results 2 0
    build reopen-b 1 --noremote_upload_local_results 2 0
    build reopen-middle-a 0 --noremote_upload_local_results 1 0 middle
    build reopen-middle-b 1 --noremote_upload_local_results 1 0 middle
    still_live 0 1 3 4 5 6 7 8
    closed "$((base + 2))"
    sha256sum -c -- "$run/growth-inputs.sha256" >"$run/growth-inputs.check"
}
