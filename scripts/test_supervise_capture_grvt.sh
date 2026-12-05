#!/bin/sh
# Smoke test: SIGTERM to the supervisor reaches the capture child, which finishes before the
# supervisor exits 143. Run with `sh scripts/test_supervise_capture_grvt.sh`.
set -u
cd "$(dirname "$0")/.."
dir=$(mktemp -d)
cat > "$dir/capture.sh" <<'CHILD'
#!/bin/sh
out=$1
trap 'sleep 1; echo closed > "$out.closed"; exit 143' TERM
echo started > "$out.started"
while :; do sleep 1; done
CHILD
GRVT_CAPTURE_DIR=$dir GRVT_CAPTURE="sh $dir/capture.sh" sh scripts/supervise_capture_grvt.sh 60 BTC_USDT_Perp >/dev/null &
supervisor=$!
for _ in 1 2 3 4 5 6 7 8 9 10; do
    ls "$dir"/*.started >/dev/null 2>&1 && break
    sleep 1
done
kill -TERM "$supervisor"
wait "$supervisor"
code=$?
status=0
[ "$code" -eq 143 ] || { echo "FAIL: supervisor exited $code, expected 143"; status=1; }
ls "$dir"/*.closed >/dev/null 2>&1 || { echo "FAIL: capture child did not finish before the supervisor exited"; status=1; }
if pgrep -f "$dir/capture.sh" >/dev/null; then
    echo "FAIL: capture child still running"
    pkill -f "$dir/capture.sh"
    status=1
fi
[ "$status" -eq 0 ] && echo "ok: SIGTERM forwarded, child closed, supervisor exited 143"
rm -rf "$dir"
exit "$status"
