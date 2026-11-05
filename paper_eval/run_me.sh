#!/usr/bin/env bash
# Forwarding wrapper to paper_eval/single_node/run_me.sh
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$SCRIPT_DIR/single_node/run_me.sh" "$@"
