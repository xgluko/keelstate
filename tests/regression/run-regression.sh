#!/bin/bash
# usage: run-regression.sh --tools DIR [--work DIR] [--json OUT]
exec python3 "$(dirname "$(readlink -f "$0")")/run-regression.py" "$@"
