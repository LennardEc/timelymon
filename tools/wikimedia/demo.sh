#!/bin/sh
# Monitor Wikimedia's recent changes for accounts that edit at bot speed
# (more than 30 pages in a minute) without a bot flag.
#
#   tools/wikimedia/demo.sh --live
#   tools/wikimedia/demo.sh --replay data/Wikimedia/demo.jsonl.gz --speed 10
#
# Arguments go to demo_trace.py. Run from the repository root after
# `cargo build --release`.
python3 tools/wikimedia/demo_trace.py --ticker "$@" \
| ./target/release/timelymon tools/wikimedia/bot_speed.mfotl -s tools/wikimedia/demo.sig -m 1 --eager-steps 2>/dev/null \
| awk -F"'" '/^\(/ { printf "\r\033[K\033[1;33m⚡ %s\033[0m is editing at bot speed, without a bot flag\n", $2; fflush() }'
