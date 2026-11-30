#!/bin/sh
# Keep a GRVT raw capture running until the window ends, one archive per run.
# Usage: scripts/supervise_capture_grvt.sh [SECONDS] SYMBOL...
# A crash, kill, REST failure or a run without feed frames (exit 3) restarts into a
# new archive after 5 seconds. The deadline (exit 0) or an operator stop
# (SIGINT/SIGTERM/SIGHUP) ends the loop. The supervisor exits with the last run's code.
set -u
cd "$(dirname "$0")/.."
seconds=10800
case "${1:-}" in
    ''|*[!0-9]*) ;;
    *) seconds=$1; shift ;;
esac
[ "$#" -gt 0 ] || set -- BTC_USDT_Perp ETH_USDT_Perp SOL_USDT_Perp
end=$(( $(date +%s) + seconds ))
code=1
mkdir -p captures/grvt
log=captures/grvt/supervisor.log
while now=$(date +%s); [ "$now" -lt "$end" ]; do
    out="captures/grvt/grvt-$(date -u +%Y%m%dT%H%M%SZ).jsonl.gz"
    echo "$(date -u +%FT%TZ) start $out ($(( end - now ))s left)" | tee -a "$log"
    python3 -I scripts/capture_grvt.py "$out" "$@" --seconds $(( end - now ))
    code=$?
    echo "$(date -u +%FT%TZ) exit $code $out" | tee -a "$log"
    case $code in
        0|129|130|143) break ;;
    esac
    sleep 5
done
echo "$(date -u +%FT%TZ) supervisor done, last exit $code" | tee -a "$log"
exit "$code"
