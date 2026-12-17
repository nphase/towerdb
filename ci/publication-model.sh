#!/bin/bash
# SPDX-License-Identifier: BUSL-1.1
# Run from the repository root with the official TLC jar and a Java runtime.
set -euo pipefail
jar=${1:?supply the path to tla2tools.jar}
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
cp model/Publication.tla model/Checkpoint.tla model/CopyMirror.tla "$dir/"
module=Publication
invariants="AtomicRecovery DurableAck ReadOrder ReplyLifetime"
run() {
    local fault=$1 expected=$2 rc=0
    {
        echo 'INIT Init'
        echo 'NEXT Next'
        echo "CONSTANT Fault = \"$fault\""
        echo "INVARIANTS $invariants"
        if [[ $expected == NoSuccess ]]; then echo 'INVARIANT NoSuccess'; fi
    } > "$dir/check.cfg"
    java -XX:+UseParallelGC -Xmx512m -cp "$jar" tlc2.TLC -workers 1 -cleanup \
        -metadir "$dir/states" -config "$dir/check.cfg" "$dir/$module.tla" \
        > "$dir/result" 2>&1 || rc=$?
    if [[ $expected == safe ]]; then
        if [[ $rc != 0 ]] || ! grep -q 'No error has been found' "$dir/result"; then
            cat "$dir/result"
            exit 1
        fi
        grep 'distinct states found' "$dir/result"
    elif [[ $rc == 0 ]] || ! grep -q "Invariant $expected is violated" "$dir/result"; then
        cat "$dir/result"
        exit 1
    fi
    echo "$fault $expected"
}
run none safe
run none NoSuccess
run skipFlush AtomicRecovery
run earlyAck DurableAck
run staleRead ReadOrder
run borrowReply ReplyLifetime
module=Checkpoint
invariants="Recovery LiveRead CursorProgress"
run none safe
run none NoSuccess
run dropMirror Recovery
run skipTargetFlush Recovery
run earlyReuse Recovery
run reuseLive LiveRead
run restartCursor CursorProgress
run eraseTarget Recovery
module=CopyMirror
invariants=Ready
run none safe
run none NoSuccess
run skipPending Ready
run skipPast Ready
run skipDelete Ready
run stale Ready
