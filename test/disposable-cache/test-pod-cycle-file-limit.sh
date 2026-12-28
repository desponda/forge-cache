#!/usr/bin/env bash
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
guard=$here/pod-cycle-file-limit.sh
[[ $(/bin/bash "$guard" /bin/bash -c 'ulimit -f') == 131072 ]]
rc=0
output=$(
    ulimit -f 64
    /bin/bash "$guard" /bin/bash -c 'printf "EXECUTED\n"' 2>/dev/null
) || rc=$?
[[ $rc == 1 && -z $output ]]
printf 'PASS Pod cycle file limit and refusal before exec\n'
