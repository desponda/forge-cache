#!/bin/bash
# Default Bash uses 1 KiB units for ulimit -f.
set +o posix
ulimit -f 131072 || exit 1
exec "$@"
