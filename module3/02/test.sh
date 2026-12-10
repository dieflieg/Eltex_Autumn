#!/bin/bash
set -u
cd "$(dirname "$0")"
ipcrm -Q 0x42524b01 2>/dev/null || true

./pubsub -b > /tmp/ps-broker.out 2>&1 &
BPID=$!
sleep 0.4
if ! kill -0 "$BPID" 2>/dev/null; then
  echo BROKER_DIED
  cat /tmp/ps-broker.out
  exit 1
fi

set +e
./pubsub -b > /tmp/ps-broker2.out 2>&1
EC=$?
set -e
echo "second broker exit=$EC"
cat /tmp/ps-broker2.out

./pubsub -s sport news > /tmp/ps-sub.out 2>&1 &
SPID=$!
sleep 0.4

printf 'hello from publisher\nsecond line\n' | ./pubsub -p sport > /tmp/ps-pub.out 2>&1
echo "publisher exit=$?"

sleep 0.4
echo "=== SUB1 ==="
cat /tmp/ps-sub.out
echo "=== BROKER ==="
cat /tmp/ps-broker.out

./pubsub -s news > /tmp/ps-sub2.out 2>&1 &
S2=$!
sleep 0.3
printf 'only sport\n' | ./pubsub -p sport > /tmp/ps-pub-sport.out 2>&1
printf 'only news\n' | ./pubsub -p news > /tmp/ps-pub-news.out 2>&1
sleep 0.4
echo "=== SUB2 ==="
cat /tmp/ps-sub2.out
echo "=== SUB1 again ==="
cat /tmp/ps-sub.out

kill -INT "$SPID"
sleep 0.5
printf 'after unsub\n' | ./pubsub -p sport > /tmp/ps-pub-after.out 2>&1
sleep 0.3
echo "=== SUB1 final ==="
cat /tmp/ps-sub.out
if kill -0 "$SPID" 2>/dev/null; then echo "SUB1 STILL ALIVE"; else echo "SUB1 exited"; fi
echo "=== BROKER after unsub ==="
cat /tmp/ps-broker.out

sleep 30 | ./pubsub -p sport > /tmp/ps-pubwait.out 2>&1 &
WPID=$!
sleep 0.5
if kill -0 "$WPID" 2>/dev/null; then echo "waiting publisher alive"; else echo "waiting publisher already dead"; fi

kill -INT "$BPID"
for i in 1 2 3 4 5 6 7 8 9 10; do
  if ! kill -0 "$BPID" 2>/dev/null; then
    echo "broker exited after ${i}s"
    break
  fi
  sleep 1
done
if kill -0 "$BPID" 2>/dev/null; then echo "BROKER STILL ALIVE"; else echo "broker gone"; fi
sleep 0.8
if kill -0 "$S2" 2>/dev/null; then echo "SUB2 STILL ALIVE"; else echo "SUB2 exited"; fi
if kill -0 "$WPID" 2>/dev/null; then echo "WAITING PUB STILL ALIVE"; else echo "waiting pub exited"; fi

echo "=== ipcs ==="
ipcs -q || true
echo "=== broker final ==="
cat /tmp/ps-broker.out
echo "=== pubwait ==="
cat /tmp/ps-pubwait.out
echo "=== sub2 final ==="
cat /tmp/ps-sub2.out

fail=0
grep -q "second line" /tmp/ps-sub.out || { echo MISSING_SECOND_LINE; fail=1; }
grep -q "after unsub" /tmp/ps-sub.out && { echo AFTER_UNSUB_LEAKED; fail=1; }
grep -q "only sport" /tmp/ps-sub2.out && { echo SUB2_GOT_SPORT; fail=1; }
grep -q "only news" /tmp/ps-sub2.out || { echo SUB2_MISSED_NEWS; fail=1; }
grep -q "Очередь удалена" /tmp/ps-broker.out || { echo QUEUE_NOT_REMOVED; fail=1; }
if [ "$fail" -ne 0 ]; then
  echo TEST_FAILED
  exit 1
fi
echo TEST_OK

kill -INT "$BPID" "$SPID" "$S2" "$WPID" 2>/dev/null || true
sleep 1
kill -KILL "$BPID" "$SPID" "$S2" "$WPID" 2>/dev/null || true
ipcrm -Q 0x42524b01 2>/dev/null || true
