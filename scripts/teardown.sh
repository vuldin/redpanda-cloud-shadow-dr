#!/usr/bin/env bash
# teardown.sh - convenience wrapper. Use run-test.sh down for the real
# orchestrated teardown (deletes shadow links + unfences + destroys both BYOC clusters).
exec "$(dirname "$0")/run-test.sh" down "$@"
