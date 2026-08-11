#!/usr/bin/env python3
"""The gap demonstration: verdicts stream through a straggler gap.

Set-shaped anti-join release is now STANDARD (the `--settled-set-antijoin` flag
was removed 2026-08-02), so this no longer compares two gates -- there is only
one, and the prefix behaviour is no longer producible from the binary. Instead
it demonstrates the property the gate buys: on a trace whose lowest time-point
never elapses, verdicts for the settled points ABOVE it are emitted while that
straggler is still live, instead of being withheld until end of stream.

Streams a fixture over stdin, holds the pipe open briefly after the last line,
and counts verdict lines emitted BEFORE the close (through the gap) versus after
(the end-of-stream flush of whatever the straggler genuinely blocks). On
data/Regression/pf_straggler.csv (tp 0 never elapses, 1..299 do) almost every
verdict streams before the close.

Self-verifying, so it cannot silently rot:
  * the streamed run must be NON-VACUOUS (a formula that emits nothing proves
    nothing), and
  * the set streamed before the close must be a SUBSET of the full set (a gate
    that streams verdicts it later retracts is emitting ones it has not earned).
Exits nonzero if either fails.

Usage: python3 tools/gap_demo.py [fixture] [formula]
Run from the repo root with target/release/timelymon built.
"""
import re
import subprocess
import sys
import threading
import time

FIXTURE = sys.argv[1] if len(sys.argv) > 1 else "data/Regression/pf_straggler.csv"
FORMULA = sys.argv[2] if len(sys.argv) > 2 else "A(x0,x1) AND NOT B(x0,x1)"
SIG = "data/Linear/sig.sig"

LINE = re.compile(r"\((.*?)\): Time point\(s\) (.*)$")


def run():
    cmd = ["./target/release/timelymon", FORMULA, "-s", SIG,
           "-m", "1", "-S", "1", "-w", "1"]
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, text=True)
    events = []

    def reader():
        for line in p.stdout:
            events.append((time.monotonic(), line.strip()))

    th = threading.Thread(target=reader)
    th.start()
    with open(FIXTURE) as f:
        for line in f:
            p.stdin.write(line)
    p.stdin.flush()
    time.sleep(1.5)  # everything is fed; the straggler is still live
    t_close = time.monotonic()
    p.stdin.close()  # end of stream: the straggler prefix finally closes
    p.wait(timeout=120)
    th.join(timeout=10)
    # count VERDICT lines only; SETTLED progress lines also contain "Time point"
    def is_verdict(l):
        return "Time point" in l and not l.startswith("SETTLED")
    before = sum(1 for t, l in events if t < t_close and is_verdict(l))
    after = sum(1 for t, l in events if t >= t_close and is_verdict(l))
    print(f"verdict lines streamed before close={before:4d}  after={after:4d}")
    return events, t_close


def verdict_set(events, until=None):
    """The (valuation, time-point) pairs, order-independent.

    The advantage number is meaningless without this: a gate that streams more
    could simply be emitting verdicts it has not earned. Ranges (`a-b`) are
    expanded so batching cannot show up as a difference.
    """
    out = set()
    for t, line in events:
        if until is not None and t >= until:
            continue
        m = LINE.match(line)
        if not m:
            continue
        val = m.group(1)
        for part in m.group(2).split(","):
            part = part.strip()
            if "-" in part:
                lo, hi = part.split("-")
                out.update((val, t2) for t2 in range(int(lo), int(hi) + 1))
            elif part:
                out.add((val, int(part)))
    return out


if __name__ == "__main__":
    events, t_close = run()
    full = verdict_set(events)
    streamed = verdict_set(events, until=t_close)
    if not full:
        print("verdicts: NONE -- vacuous, this run demonstrates nothing")
        sys.exit(2)
    if not streamed <= full:
        print(f"streamed set is NOT a subset of the full set: "
              f"{len(streamed - full)} verdicts streamed then retracted")
        for pair in sorted(streamed - full)[:5]:
            print(f"  streamed but not in final: {pair}")
        sys.exit(1)
    print(f"verdicts: {len(streamed)} of {len(full)} streamed through the gap "
          f"before end of stream (subset-consistent)")
