# TimelyMon

**A parallel, streaming monitor for first-order temporal properties, built to cope with events that arrive late and out of order.**

You describe a property of a stream of events — *"no user deletes data without having logged in during the last 10 seconds"* — as a formula in metric first-order temporal logic (MFOTL). TimelyMon watches the stream and reports every violation (or satisfaction) as soon as it is certain, with the exact values that caused it. It runs on [Timely Dataflow](https://github.com/TimelyDataflow/timely-dataflow), so it scales across worker threads, and it does not need the stream to be sorted.

![TimelyMon on Wikipedia's edit stream, reporting accounts that edit at bot speed without a bot flag](docs/wikimedia-raw.gif)

*TimelyMon on six minutes of Wikimedia's live edit stream (replayed at 4×), reporting each account the moment it starts editing more than 30 pages a minute without a bot flag. See [Watch Wikipedia](#watch-wikipedia), which also builds a small application on top.*

## Why TimelyMon

- **Out-of-order by design.** Real event streams arrive shuffled, delayed and in bursts. TimelyMon accepts events in any order and gives the same verdicts as if they had come in order.
- **Answers as early as possible.** A verdict is printed the moment the events seen so far decide it, even while earlier parts of the stream are still missing. A `SETTLED` line tells you when a stretch of the stream can no longer produce verdicts.
- **Parallel.** Add workers with `-w N`; the data is partitioned by the values in the formula and processed concurrently.
- **First-order and metric.** Variables, joins across events, negation, past *and* future operators with time bounds, aggregations (`CNT`, `SUM`, `AVG`, `MIN`, `MAX`, `MED`) and recursive definitions (`LETPAST`).
- **Bounded state.** Operators forget what can no longer matter, so memory follows the time windows in the formula rather than the length of the stream.
- **Online or offline.** Pipe a live stream into stdin, or point it at a file.

## Quick start

You need a Rust toolchain ([rustup](https://www.rust-lang.org/tools/install), Rust 1.84 or newer).

```sh
git clone https://github.com/LennardEc/timelymon.git
cd timelymon
cargo build --release
```

Write a small trace, `trace.csv`: one event per line, with its time point (`tp`), timestamp (`ts`) and values.

```text
Login,  tp=0, ts=0,  u=alice
Login,  tp=1, ts=5,  u=bob
Delete, tp=2, ts=7,  u=alice
Delete, tp=3, ts=20, u=carol
Delete, tp=4, ts=30, u=bob
```

Ask which deletions had no login by the same user in the 10 time units before:

```sh
./target/release/timelymon 'Delete(u) AND NOT ONCE[0,10] Login(u)' trace.csv
```

```text
(time point 3): ('carol')
(time point 4): ('bob')
```

Alice logged in 7 units before her deletion, so she is fine. Carol never logged in, and Bob's login is 25 units old.

Shuffle the lines of `trace.csv` into any order and run it again: the verdicts are the same.

## Streaming, out of order

On stdin, TimelyMon works online. Events can arrive in any order, and *claims* tell the monitor which parts of the stream are complete:

- `>WATERMARK w<` — every time point below `w` is complete.
- `>ELAPSED tp<` — time point `tp` is complete.

```sh
printf '%s\n' \
  'Login, tp=0, ts=0, u=alice' \
  '>WATERMARK 1<' \
  'Delete, tp=3, ts=20, u=carol' \
  'Login, tp=1, ts=5, u=bob' \
  '>WATERMARK 2<' \
  'Delete, tp=2, ts=7, u=alice' \
  '>ELAPSED 3<' \
  'Delete, tp=4, ts=30, u=bob' \
| ./target/release/timelymon 'Delete(u) AND NOT ONCE[0,10] Login(u)' -m 1 -S 1
```

```text
SETTLED: Time point(s) 0
SETTLED: Time point(s) 1
('carol'): Time point(s) 3
SETTLED: Time point(s) 3
('bob'): Time point(s) 4
SETTLED: Time point(s) 2
SETTLED: Time point(s) 4
```

Carol's violation at time point 3 is reported before time point 2 has even arrived: nothing at time point 2 can change it.

## Watch Wikipedia

[Wikimedia's EventStreams](https://stream.wikimedia.org/v2/stream/recentchange) publishes every edit to every Wikipedia, Wikidata and Commons page as it happens, around 40 a second. This example finds accounts that edit at bot speed without being flagged as bots.

### 1. The trace

[`tools/wikimedia/demo_trace.py`](tools/wikimedia/demo_trace.py) turns the stream into TimelyMon input: `Edit`, `Create`, `Delete` and `Block` facts, one time point per second, and a watermark once a second is complete. It reads the live stream (`--live`) or a recording; [`data/Wikimedia/demo.jsonl.gz`](data/Wikimedia/demo.jsonl.gz) holds six minutes of it.

```sh
python3 tools/wikimedia/demo_trace.py --replay data/Wikimedia/demo.jsonl.gz --speed 0 --lateness 10
```

```text
tp=0, ts=1796993981
Edit, tp=0, ts=1796993981, a0=InternetArchiveBot, a1=Магальянес__провинция_, a2=kywiki, a3=bot
Edit, tp=0, ts=1796993981, a0=Ishtiak_Abdullah, a1=Q90021427, a2=wikidatawiki, a3=human
Edit, tp=0, ts=1796993981, a0=Bouzinac, a1=Q10931396, a2=wikidatawiki, a3=human
...
```

`Edit(user, page, wiki, bot)` is one edit. `--speed 0` replays the recording as fast as possible (`--speed 4` keeps its pace at 4×). Events from different wikis arrive slightly out of order; `--lateness 10` waits 10 seconds before it declares a second complete.

### 2. TimelyMon on the trace

The property, in [`tools/wikimedia/bot_speed.mfotl`](tools/wikimedia/bot_speed.mfotl):

```text
LET fast(u) =
  EXISTS c. ((c <- CNT p; u ONCE[0,59] (EXISTS w. Edit(u, p, w, 'human')))
             AND c > 30)
IN fast(u) AND NOT PREVIOUS[0,1] fast(u)
```

An account is *fast* at a moment when it has edited more than 30 different pages in the last minute while not flagged as a bot; the formula reports the moment it becomes fast. Pipe the trace into TimelyMon:

```sh
python3 tools/wikimedia/demo_trace.py --replay data/Wikimedia/demo.jsonl.gz --speed 0 --lateness 10 \
  | ./target/release/timelymon tools/wikimedia/bot_speed.mfotl -s tools/wikimedia/demo.sig -m 1
```

```text
SETTLED: Time point(s) 0
...
SETTLED: Time point(s) 7
('FingerWiki'): Time point(s) 8
SETTLED: Time point(s) 8
...
SETTLED: Time point(s) 33
('Ishtiak_Abdullah'): Time point(s) 34
SETTLED: Time point(s) 34
('Printstream'): Time point(s) 35
('Yukkuri_Shambis'): Time point(s) 35
SETTLED: Time point(s) 35
SETTLED: Time point(s) 36
('Bouzinac'): Time point(s) 37
...
```

Each verdict names the account and the second (time point) it became fast. A `SETTLED` line says no verdict can come for that second any more. The GIF at the top is this pipeline with `--speed 4` and `--eager-steps`. Both GIFs are rendered with [VHS](https://github.com/charmbracelet/vhs) from [`tools/wikimedia/raw.tape`](tools/wikimedia/raw.tape) and [`tools/wikimedia/app.tape`](tools/wikimedia/app.tape).

### 3. A polished view

[`tools/wikimedia/demo.sh`](tools/wikimedia/demo.sh) is the same pipeline, with a status line of the stream (`--ticker`) and the verdicts reformatted:

```sh
python3 tools/wikimedia/demo_trace.py --ticker "$@" \
| ./target/release/timelymon tools/wikimedia/bot_speed.mfotl -s tools/wikimedia/demo.sig -m 1 --eager-steps 2>/dev/null \
| awk -F"'" '/^\(/ { printf "\r\033[K\033[1;33m⚡ %s\033[0m is editing at bot speed, without a bot flag\n", $2; fflush() }'
```

`--eager-steps` makes TimelyMon process each line as soon as it arrives. On the recording:

```sh
tools/wikimedia/demo.sh --replay data/Wikimedia/demo.jsonl.gz --speed 4 --lateness 10
```

![The demo application: a status line of the stream and one highlighted line per account that starts editing at bot speed](docs/wikimedia-app.gif)

Point it at the live stream instead (Ctrl-C to stop):

```sh
tools/wikimedia/demo.sh --live
```

## The formula language

| Construct | Example |
|---|---|
| Predicates and constants | `Login(u)`, `Transfer(u, 'EUR', a)` |
| Connectives | `AND`, `OR`, `NOT`, `IMPLIES` |
| Quantifier | `EXISTS x. P(x, y)` |
| Comparisons | `x = 5`, `a > b` |
| Past operators | `PREVIOUS[0,3] φ`, `ONCE[0,10] φ`, `φ SINCE[0,*) ψ` |
| Future operators | `NEXT[0,3] φ`, `EVENTUALLY[0,10] φ`, `φ UNTIL[2,8] ψ` |
| Aggregations | `c <- CNT x; u ONCE[0,60] Edit(u, x)` (also `SUM`, `AVG`, `MIN`, `MAX`, `MED`) |
| Definitions | `LET p(x) = ... IN ...`, recursive `LETPAST p(x) = ... IN ...` |

Intervals are `[a,b]` in timestamp units; `*` means unbounded. A formula must be *monitorable*, meaning its verdicts are finite: negation appears as `φ AND NOT ψ` (where ψ uses only variables of φ) or as `(NOT φ) SINCE ψ` / `(NOT φ) UNTIL ψ`. Check a formula and see how TimelyMon will evaluate it with `-c`:

```sh
./target/release/timelymon 'Delete(u) AND NOT ONCE[0,10] Login(u)' -c
```

A signature file (`-s`) gives each predicate's argument types, for example `Login(string)` or `Transfer(string,string,int)`. Without one, TimelyMon infers them.

## Input format

One line per event, timestamp or claim:

| Line | Meaning |
|---|---|
| `A, tp=1, ts=10, x=5, y=abc` | Event `A(5, abc)` at time point 1, timestamp 10. The argument names are ignored; their order counts. |
| `tp=2, ts=12` | Time point 2 exists and has timestamp 12, with no events. |
| `>WATERMARK w<` | Every time point below `w` is complete (stdin and files). |
| `>ELAPSED tp<` | Time point `tp` is complete (stdin only). |

Time points can arrive in any order. Timestamps must not decrease along time points. Lines that do not parse are reported on stderr and skipped.

## Output

| `-m` | Output |
|---|---|
| `0` (default) | Sorted by time point, `(time point tp): (..) (..)`, to the file given by `-o` or to stdout. |
| `1` | Each verdict as soon as it is known, `(..): Time point(s) a-b`, plus `SETTLED` lines. |
| `2` | As `1`, collected into batches of at least `-b` lines. |
| `3` | No output (for benchmarking). |

## Common options

| Option | Meaning |
|---|---|
| `-w N` | Number of worker threads (default 1). |
| `-s FILE` | Signature file. |
| `-o FILE` | Write output to a file. |
| `-m N` | Output mode, see above. |
| `-S N` | Events read per computation step (default 1000). Lower means lower latency, higher means higher throughput. |
| `--eager-steps` | On stdin, step as soon as no more input is waiting. |
| `--progress` | On stdin, print `#progress N` once the first `N` input lines are processed. |
| `--tp-eq-ts` | The input promises that every time point's number is its timestamp, which lets TimelyMon answer more verdicts early. |
| `-c` | Check the formula, print its plan and exit. |

`./target/release/timelymon --help` lists them all.

## Development

```sh
cargo test --release                      # unit and integration tests
cargo build --release --features checks   # release build with the internal invariant checks armed
```

The repository also builds a few helper tools in `target/release/`:

- `verify` — differential testing against VeriMon under many input orders.
- `memcap` — runs a command under memory and time limits (useful on macOS, which ignores `ulimit -v`).
- `range_diff`, `compare`, `count_output` — compare and count verdicts across runs and monitors.
- `step_latency`, `scale`, `claim_gen` — latency, scalability and input-completeness tooling for the evaluations.

## Publications

TimelyMon was first presented in a tool paper at Runtime Verification 2024 (RV 2024). The instructions to reproduce that paper's evaluation are in [rv24.md](rv24.md).

## License

TimelyMon is released under the [GNU Lesser General Public License v3.0](LICENSE).
