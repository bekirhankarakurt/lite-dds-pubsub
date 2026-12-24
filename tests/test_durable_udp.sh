#!/usr/bin/env bash
# End-to-end check of late-joiner history: the example programs over real multicast on loopback.
# Usage: test_durable_udp.sh <sensor_publisher> <logger_subscriber>
# Every step waits for a condition with a deadline, so a slow machine only makes the test slower.
set -u

publisher=$1
logger=$2
net=(--port 17460)
rate=100       # samples per second
history=100    # samples that exist before the late joiners start
deadline=15    # seconds allowed for each step
tmp=$(mktemp -d)
pub_pid=
durable_pid=

cleanup() {
    [ -n "$durable_pid" ] && kill "$durable_pid" 2>/dev/null
    [ -n "$pub_pid" ] && kill "$pub_pid" 2>/dev/null
    wait
    rm -rf "$tmp"
}
trap cleanup EXIT

fail() {
    echo "FAIL: $*"
    for f in "$tmp"/*.log; do
        echo "--- ${f##*/} ($(wc -l < "$f") lines)"
        head -n 8 "$f"
        echo "..."
        tail -n 4 "$f"
    done
    exit 1
}

now_ms() { echo $(($(date +%s%N) / 1000000)); }
seqs() { sed -n 's/^seq= *\([0-9][0-9]*\) .*/\1/p' "$1"; }
first_seq() { seqs "$1" | head -n 1; }
last_seq() { seqs "$1" | tail -n 1; }

# Waits until the durable logger has printed a sample with at least the given sequence number.
wait_for_seq() {
    local end=$(($(now_ms) + deadline * 1000)) last
    while true; do
        last=$(last_seq "$tmp/durable.log")
        [ "${last:-0}" -ge "$1" ] && return
        kill -0 "$durable_pid" 2>/dev/null || fail "durable logger exited early"
        [ "$(now_ms)" -lt "$end" ] || fail "durable logger did not reach seq $1 (last: ${last:-none})"
        sleep 0.02
    done
}

# Probe for multicast support, like the unit tests that skip without it.
if ! "$logger" "${net[@]}" --duration 0.01 > "$tmp/probe.log" 2>&1; then
    grep -q 'udp transport:' "$tmp/probe.log" || fail "logger_subscriber does not start"
    cat "$tmp/probe.log"
    exit 77
fi

started_ms=$(now_ms)
"$publisher" "${net[@]}" --rate "$rate" --depth 60000 --wait "$deadline" > "$tmp/publisher.log" 2>&1 &
pub_pid=$!

# A first subscriber proves that the history exists: it exits after receiving that many samples.
timeout "$deadline" "$logger" "${net[@]}" --count "$history" --record "$tmp/session.ldds" > "$tmp/witness.log" 2>&1 ||
    fail "first subscriber did not receive $history samples"
published=$(last_seq "$tmp/witness.log")
[ "$published" -ge "$history" ] || fail "first subscriber stopped at seq $published"

# Without --durable a late joiner starts at the live samples.
timeout "$deadline" "$logger" "${net[@]}" --count 5 > "$tmp/volatile.log" 2>&1 || fail "volatile logger got no live samples"
first=$(first_seq "$tmp/volatile.log")
[ "$first" -gt "$published" ] || fail "volatile logger replayed history from seq $first (published before: $published)"

# With --durable it starts at the first sample.
"$logger" "${net[@]}" --durable > "$tmp/durable.log" 2>&1 &
durable_pid=$!
wait_for_seq 1
# The publisher never runs ahead of its rate, so this many samples can exist now; later ones are live.
bound=$((($(now_ms) - started_ms) * rate / 1000 + 1))
wait_for_seq $((bound + 10))
kill -0 "$pub_pid" 2>/dev/null || fail "publisher exited early"
kill -TERM "$durable_pid"
wait "$durable_pid" || fail "durable logger exited with an error"
durable_pid=

seqs "$tmp/durable.log" | awk '$1 != NR { exit 1 }' || fail "durable logger did not print 1, 2, 3, ... in order"
grep -q ' lost=0 ' "$tmp/durable.log" || fail "durable logger reported lost samples"

# --count is exact even when many samples arrive at once, as they do from a capture or a history replay.
timeout "$deadline" "$logger" --replay "$tmp/session.ldds" --count 5 > "$tmp/replay.log" 2>&1 || fail "capture replay failed"
[ "$(seqs "$tmp/replay.log" | wc -l)" -eq 5 ] || fail "--count 5 printed $(seqs "$tmp/replay.log" | wc -l) samples"
grep -q '^received=5 ' "$tmp/replay.log" || fail "--count 5 summary does not say received=5"

echo "history before joining: at least $published, volatile started at $first, durable got 1-$(last_seq "$tmp/durable.log")"
