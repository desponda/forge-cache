# Sourced after volumes.sh. Run before capturing the real volume identities.

volume_control_refused() {
    local expected=$1 output rc=0
    shift
    output=$( ( "$@" ) 2>&1 ) || rc=$?
    [[ $rc == 1 && $output == *"$expected"* ]] ||
        die "expected refusal $expected (got exit $rc): $output"
}

volume_controls() (
    local probe
    # Validate each scratch parent before making temporary entries there.
    volume_identity "${owner_root[1]}" 'owner 1' empty >/dev/null ||
        die 'invalid owner 1 scratch parent for volume controls'
    volume_identity "$spare_root" spare empty >/dev/null ||
        die 'invalid spare scratch parent for volume controls'

    (
        probe=$(mktemp -d -- "${owner_root[1]}/.forge-volume-control.XXXXXXXX") ||
            die 'cannot create owner volume control directory'
        trap '
            rc=$?
            for owned in "$probe/first" "$probe/second" "$probe/original"; do
                if [[ -d $owned && ! -L $owned ]]; then rmdir -- "$owned" || rc=1; fi
            done
            rmdir -- "$probe" || rc=1
            exit "$rc"
        ' EXIT
        trap 'exit 143' HUP TERM
        trap 'exit 130' INT
        mkdir -m 700 -- "$probe/first" "$probe/second" ||
            die 'cannot create distinct owner volume control roots'
        [[ ! $probe/first -ef $probe/second ]] || die 'duplicate control roots must be distinct'
        (
            owner_root[1]=$probe/first
            owner_root[2]=$probe/second
            volume_control_refused 'owner 2 and owner 1 must be on different ext4 filesystems' volumes_check
        ) || die 'same-filesystem refusal control failed'

        owner_root[1]=$probe/first
        volumes_check || die 'could not capture the original control directory identity'
        # Keep the original inode allocated so a new directory could never
        # pass this control by immediately reusing the original inode.
        mv -T -- "$probe/first" "$probe/original" &&
            mkdir -m 700 -- "$probe/first" || die 'cannot substitute the owner control directory'
        volume_control_refused 'original: owner 1 mount or directory identity changed' volumes_prove original
    ) || die 'owner volume controls failed'

    (
        probe=$(mktemp -d -- "$spare_root/.forge-volume-control.XXXXXXXX") ||
            die 'cannot create spare volume control directory'
        trap '
            rc=$?
            rm -f -- "$probe/.occupied" || rc=1
            rmdir -- "$probe" || rc=1
            exit "$rc"
        ' EXIT
        trap 'exit 143' HUP TERM
        trap 'exit 130' INT
        (set -o noclobber; printf 'fixture\n' >"$probe/.occupied") ||
            die 'cannot create hidden spare control entry'
        spare_root=$probe
        volume_control_refused 'spare directory must be empty' volumes_check
    )
)
