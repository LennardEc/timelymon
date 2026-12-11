#!/usr/bin/env python3
"""Turn Wikimedia's recent-change stream into TimelyMon input.

    python3 tools/wikimedia/demo_trace.py --live | ./target/release/timelymon FORMULA -m 1 --eager-steps
    python3 tools/wikimedia/demo_trace.py --record rc.jsonl --seconds 300
    python3 tools/wikimedia/demo_trace.py --replay rc.jsonl --speed 4 | ./target/release/timelymon ...

Every event becomes one fact, in the order the stream delivers it:

    Edit(user, page, wiki, bot)      an edit of an existing page
    Create(user, page, wiki, bot)    a new page
    Delete(user, page, wiki)         a page deletion (by an administrator)
    Block(user, target, wiki)        a user blocking another user

A time point is one second of the events' own timestamps, counted from the
first second seen, so tp and ts are equal up to that offset. The stream
delivers events slightly out of order across wikis. The script names each
second as soon as an event reaches it, and settles a second with a
WATERMARK once events have reached --lateness seconds past it; a later event
for a settled second is dropped (and counted on stderr).

Values keep letters (of any script), digits and `.:-_`; anything else becomes `_`, so they
stay single tokens in the monitor's input format. --record keeps the raw
events with their receipt time, so --replay can reproduce the stream's pace.
"""
import argparse
import gzip
import json
import shutil
import re
import sys
import time
import urllib.request

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
UNSAFE = re.compile(r"[^\w.:\-]")


KEEP = ("type", "wiki", "user", "bot", "title", "timestamp", "log_type", "log_action", "rx")


def open_text(path, mode):
    """Open a text file, gzipped when its name ends in .gz."""
    if path.endswith(".gz"):
        return gzip.open(path, mode + "t", encoding="utf-8")
    return open(path, mode, encoding="utf-8")


class Ticker:
    """A status line on stderr: the stream's clock, the events so far and the latest edit."""

    def __init__(self):
        self.n, self.last = 0, 0.0

    def show(self, ev, values):
        self.n += 1
        now = time.time()
        if now - self.last < 0.08:
            return
        self.last = now
        clock = time.strftime("%H:%M:%S", time.gmtime(ev["timestamp"]))
        text = f"{clock} UTC  {self.n:>6,} events   {values[2]:<14} {values[0]}: {values[1]}"
        width = shutil.get_terminal_size((100, 20)).columns - 1
        sys.stderr.write(f"\r\033[K\033[2m{text[:width]}\033[0m")
        sys.stderr.flush()


def clean(value):
    return UNSAFE.sub("_", str(value)) or "_"


def live_events():
    req = urllib.request.Request(
        URL, headers={"User-Agent": "timelymon-demo/1.0", "Accept": "text/event-stream"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        for raw in resp:
            line = raw.decode("utf-8", "replace")
            if line.startswith("data: "):
                try:
                    ev = json.loads(line[6:])
                except json.JSONDecodeError:
                    continue
                ev["rx"] = int(time.time() * 1000)
                yield ev


def replay_events(path, speed):
    start_wall = start_rx = None
    with open_text(path, "r") as f:
        for line in f:
            ev = json.loads(line)
            if speed > 0 and "rx" in ev:
                if start_rx is None:
                    start_wall, start_rx = time.time(), ev["rx"]
                wait = (ev["rx"] - start_rx) / 1000 / speed - (time.time() - start_wall)
                if wait > 0:
                    time.sleep(wait)
            yield ev


def fact(ev):
    """The fact for an event, as (predicate, [values]), or None."""
    kind, wiki, user = ev.get("type"), ev.get("wiki"), ev.get("user")
    if not wiki or not user:
        return None
    bot = "bot" if ev.get("bot") else "human"
    page = ev.get("title", "")
    if kind == "edit":
        return "Edit", [user, page, wiki, bot]
    if kind == "new":
        return "Create", [user, page, wiki, bot]
    if kind == "log" and ev.get("log_type") == "delete" and ev.get("log_action") == "delete":
        return "Delete", [user, page, wiki]
    if kind == "log" and ev.get("log_type") == "block" and ev.get("log_action") == "block":
        return "Block", [user, page.split(":", 1)[-1], wiki]
    return None


def convert(events, lateness, out, ticker=None):
    first = None        # the first second seen: time point 0
    named = -1          # every time point up to here has a timestamp line
    settled = 0         # time points below this are settled
    dropped = 0
    for ev in events:
        f = fact(ev)
        ts = ev.get("timestamp")
        if f is None or ts is None:
            continue
        if first is None:
            first = ts
        tp = ts - first
        if tp < settled:
            dropped += 1
            continue
        while named < tp:
            named += 1
            out.write(f"tp={named}, ts={named + first}\n")
        pred, values = f
        if ticker:
            ticker.show(ev, values)
        args ="".join(f", a{i}={clean(v)}" for i, v in enumerate(values))
        out.write(f"{pred}, tp={tp}, ts={ts}{args}\n")
        if named - lateness > settled:
            settled = named - lateness
            out.write(f">WATERMARK {settled}<\n")
        out.flush()
    if dropped:
        print(f"demo_trace: dropped {dropped} events later than --lateness", file=sys.stderr)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--live", action="store_true", help="read the live stream")
    src.add_argument("--replay", metavar="FILE", help="replay a recording made with --record")
    src.add_argument("--record", metavar="FILE", help="record the live stream to FILE and exit")
    ap.add_argument("--seconds", type=float, default=300, help="length of a --record (default 300)")
    ap.add_argument("--speed", type=float, default=1, help="--replay pace; 0 = as fast as possible")
    ap.add_argument("--lateness", type=int, default=30, help="seconds before a second is settled (default 30)")
    ap.add_argument("--ticker", action="store_true", help="show a status line of the stream on stderr")
    args = ap.parse_args()

    try:
        if args.record:
            deadline, n = time.time() + args.seconds, 0
            with open_text(args.record, "w") as out:
                for ev in live_events():
                    if time.time() > deadline:
                        break
                    ev = {k: ev[k] for k in KEEP if k in ev}
                    out.write(json.dumps(ev, ensure_ascii=False, separators=(",", ":")) + "\n")
                    n += 1
            print(f"demo_trace: recorded {n} events", file=sys.stderr)
            return
        events = live_events() if args.live else replay_events(args.replay, args.speed)
        convert(events, args.lateness, sys.stdout, Ticker() if args.ticker else None)
    except (KeyboardInterrupt, BrokenPipeError):
        pass
    finally:
        if args.ticker:
            sys.stderr.write("\r\033[K")


if __name__ == "__main__":
    main()
