#!/bin/sh
# Keep a GRVT raw capture running until the window ends, one archive per run.
# Usage: scripts/supervise_capture_grvt.sh [SECONDS] SYMBOL...
# A crash, kill or an incomplete run (exit 3) restarts into a new archive after
# 5 seconds; the capture retries a failed REST request itself. The deadline (exit 0)
# or an operator stop ends the loop.
# SIGTERM, SIGINT or SIGHUP to the supervisor is forwarded to the running capture, which
# closes its archive; the supervisor waits for it and exits 128 + the signal number.
# Otherwise the supervisor exits with the last run's code. GRVT_CAPTURE_DIR (default
# captures/grvt) and GRVT_CAPTURE (default the Python capture) exist for the smoke test.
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
child=
stop=
mkdir -p "${GRVT_CAPTURE_DIR:=captures/grvt}"
log=$GRVT_CAPTURE_DIR/supervisor.log
forward() {
    stop=$1
    [ -n "$child" ] && kill -s "$2" "$child" 2>/dev/null
}
trap 'forward 143 TERM' TERM
trap 'forward 130 INT' INT
trap 'forward 129 HUP' HUP
while [ -z "$stop" ] && now=$(date +%s) && [ "$now" -lt "$end" ]; do
    out="$GRVT_CAPTURE_DIR/grvt-$(date -u +%Y%m%dT%H%M%SZ).jsonl.gz"
    echo "$(date -u +%FT%TZ) start $out ($(( end - now ))s left)" | tee -a "$log"
    ${GRVT_CAPTURE:-python3 -I scripts/capture_grvt.py} "$out" "$@" --seconds $(( end - now )) &
    child=$!
    while :; do
        wait "$child"
        code=$?
        kill -0 "$child" 2>/dev/null || break
    done
    child=
    echo "$(date -u +%FT%TZ) exit $code $out" | tee -a "$log"
    [ -n "$stop" ] && break
    case $code in
        0|129|130|143) break ;;
    esac
    sleep 5 &
    wait $!
done
[ -n "$stop" ] && code=$stop
echo "$(date -u +%FT%TZ) supervisor done, last exit $code" | tee -a "$log"
exit "$code"
