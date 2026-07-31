#!/usr/bin/env python3
"""The gap demonstration: prefix gate vs settled-set gate on a straggler trace.

Streams a fixture over stdin, holds the pipe open briefly after the last line,
and counts verdict lines emitted while the straggler is still live (before the
close) versus after end-of-stream. On data/Regression/pf_straggler.csv (tp 0
never elapses, 1..299 do) the prefix gate emits NOTHING before the close and
the settled-set gate streams almost everything through the gap; the verdict
SETS are identical either way.

Exits nonzero if the two gates disagree, or if both produced nothing (a\nvacuous run proves neither correctness nor advantage).\n\nUsage: python3 tools/gap_demo.py [fixture] [formula]
Defaults reproduce the numbers recorded in the commit that landed input
islands: prefix 0/719, settled-set 789/6, 795 identical (tuple, tp) pairs.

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


def run(settled_set: bool):
    cmd = ["./target/release/timelymon", FORMULA, "-s", SIG,
           "-m", "1", "-S", "1", "-w", "1"]
    if settled_set:
        cmd.append("--settled-set-antijoin")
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
    before = sum(1 for t, l in events if t < t_close and "Time point" in l)
    after = sum(1 for t, l in events if t >= t_close and "Time point" in l)
    mode = "settled-set" if settled_set else "prefix    "
    print(f"{mode} gate: verdict lines before close={before:4d}  after={after:4d}")
    return events


LINE = re.compile(r"\((.*?)\): Time point\(s\) (.*)$")


def verdict_set(events):
    """The (valuation, time-point) pairs a run reported, order-independent.

    The advantage number is meaningless without this: a gate that streams more
    could simply be emitting verdicts it has not earned. Ranges (`a-b`) are
    expanded so the two gates' different batching cannot show up as a diff.
    """
    out = set()
    for _, line in events:
        m = LINE.match(line)
        if not m:
            continue
        val = m.group(1)
        for part in m.group(2).split(","):
            part = part.strip()
            if "-" in part:
                lo, hi = part.split("-")
                out.update((val, t) for t in range(int(lo), int(hi) + 1))
            elif part:
                out.add((val, int(part)))
    return out


if __name__ == "__main__":
    prefix = run(False)
    settled = run(True)
    a, b = verdict_set(prefix), verdict_set(settled)
    if a == b:
        # An empty agreement is not agreement: it means the formula produced
        # nothing on this fixture and the comparison proved nothing.
        if not a:
            print("verdict sets: BOTH EMPTY -- vacuous, this run demonstrates nothing")
            sys.exit(2)
        print(f"verdict sets: identical ({len(a)} pairs)")
    else:
        print(f"verdict sets: DIFFER  prefix={len(a)} settled={len(b)} "
              f"only-in-prefix={len(a - b)} only-in-settled={len(b - a)}")
        for pair in sorted(a - b)[:5]:
            print(f"  lost by settled-set gate: {pair}")
        for pair in sorted(b - a)[:5]:
            print(f"  spurious in settled-set gate: {pair}")
        sys.exit(1)
