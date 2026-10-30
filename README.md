# RV 24 Tool Paper Evaluation

## Prerequisites
- **Rust:** [Install Rust](https://www.rust-lang.org/tools/install) (rustup 1.27.1 (54dd3d00f 2024-04-24))
- **Python 3:** [Download Python 3](https://www.python.org/downloads/)
- **MonPoly:** [Get MonPoly](https://bitbucket.org/jshs/monpoly/src/master/)

## Command line tools
- **curl**
- **grep**
- **sed**
- **jq**

### memcap: a memory and time limit for a run
macOS does not enforce `ulimit -v` or `ulimit -d`, so a run whose memory grows without bound can drive the machine into swap. `memcap`, built with the project (`target/release/memcap`), runs a command and kills every process of the run (SIGKILL) when one of them has a physical footprint above the per-process limit, when their footprints sum to more than the total limit, when the time limit passes, or when memcap itself receives SIGHUP, SIGINT or SIGTERM:
```sh
./target/release/memcap <per-process MB> <total MB> <seconds> [--peak FILE] -- command [args...]
./target/release/memcap 8192 8192 600 --peak peak.txt -- ./target/release/timelymon "ONCE[0,10] A(a,b)" data/RV24/Linear/Linear_200.csv -w 1 -m 0
./target/release/memcap 8192 8192 2400 -- cargo test --release
```
- The processes of a run are the command's process group (the command leads a new one) and every descendant of the command, also one that leads a process group of its own. When the command exits by itself, what is left of them is killed too: its process group, and the descendants in other groups that the last measurement saw.
- The footprint is what Activity Monitor shows on macOS (resident and compressed memory) and resident plus swapped memory (`VmRSS` + `VmSwap`) on Linux. It is measured every 50 ms, so a process can pass a limit by what it allocates in that time before it is killed. On other systems only the time limit holds.
- Exit code: the command's own (128 + n when signal n ended it); 123 when a memory limit stopped the run, 124 when the time limit did, 128 + n when memcap received signal n; 2 for a usage error, 127 when the command cannot be started. The reason for a stop goes to stderr.
- `--peak FILE` writes the highest footprints seen, of one process and of all together: `peak_process_mb=P peak_total_mb=T`.

### step_latency: the step latency of an open-loop replay
`step_latency` reads the OnlineExperimentDriver's log of an open-loop run (`--open-loop`, as `data/Wikimedia_stream/live/progress_free_week/run_online.py` keeps it, `.zst` or not) and the run's `.rx` file of due times, and prints the steps and their p50, p99, p99.9 and max latency in wall ms as JSON:
```sh
./target/release/step_latency R1_bot_like_editing.log.zst --rx recentchange.rx --speed 250 --name R1 [--json R1.json] [--tsv steps.tsv]
```
- A step is TimelyMon's input lines between two `#progress N` answers, or MonPoly's one block per `Current timepoint: k` answer. Its latency is the answer's time minus its start, the later of the previous answer and the slot of the step's first line; slot = offset + (due - first due) / speed. The offset is the smallest bound from the driver's `[Sent]` marks and from the answers, since nothing is answered before it is due. The first step (start-up) is left out.
- Latencies are wall time, not scaled by the speed. Percentiles interpolate linearly between ranks.
- `--tsv FILE` appends one row (`name monitor steps p50_ms p99_ms p99.9_ms max_ms`), under a header when the file is new. Exit code 2 on an error, for example an `.rx` file shorter than the log's input.

### range_diff: two runs' verdicts as time-point sets
`range_diff` compares two runs' verdicts per valuation as sets of time points, so runs that cut their verdicts into different ranges compare equal. Each run is TimelyMon's `-m 1`/`-m 2` output or MonPoly's `-verbose` output, plain or in a driver log, `.zst` or not:
```sh
./target/release/range_diff new/R6_block_evasion.log.zst monpoly_open_250x/R6_block_evasion.log.zst --ignore-quotes [--facts-in trace.csv] [--from N] [--to N] [--show 10]
```
- `SETTLED` and `#progress` lines are not verdicts. A MonPoly verdict is filed under its timestamp, which is TimelyMon's time point under `--tp-eq-ts`.
- `--ignore-quotes` drops every `'`, `"` and `\` from the valuations: TimelyMon quotes strings with `'`, MonPoly with `"` and escapes with `\`.
- Exit code 0 when the verdicts agree, 1 when they differ, 2 on an error.


## Download the Project
### Clone Repository
To clone the repository, use the following command:
```sh
git clone https://git.ku.dk/kfx532/timelymon.git
```
## Compile Project
Navigate to `PATH_TO_PROJECT/timelymon` and execute:
```sh
cargo build -r
```

## General Usage
### Offline and Online Monitoring
The monitor supports two modes: offline and online monitoring.

- **Offline Monitoring:** Operates on pre-existing datasets. Specify the dataset using a flag.
- **Online Monitoring:** Handles continuously streamed data. Stream the data source directly into the monitor.

### Options and Flags

- **MFOTL Formula to Monitor:**
  ```"(ONCE[0,10]A(a,b) AND B(b,c) AND EVENTUALLY[0,10]C(c,d))"```

- **Path to Dataset:**  
  ```data/Linear/Linear_50.csv```

- **Number of Workers (optional, default: 1):**  
  ```-w 6```

- **Output Mode (optional, default: 0):**  
  ```-m 1```
  * 0: Write to file, sorted by time point, one line `(time point tp): (..) (..)` per time point (prints to stdout when no output file is given)
  * 1: Print to stdout (potentially out-of-order)
  * 2: Print to stdout in batches of at least `-b` lines (default 1), and the lines left when the input ends (potentially out-of-order)
  * 3: Disregard output

  Modes 1 and 2 print a verdict as `(..): Time point(s) a` or `(..): Time point(s) a-b`, and announce time points with `SETTLED: Time point(s) a-b` once no verdict can come for them any more. Worker 0 alone prints the SETTLED lines: each time point is announced once, after every verdict at it, and at the end of the input every time point up to the highest one the input named is announced, also those after the last verdict. Under mode 1 every worker prints its own verdicts; under mode 2 every line goes to worker 0, which prints the batches, so a batch's verdicts come before the SETTLED line that covers them at every `-b`. A refused input line ends the run with exit code 2 at once: under mode 2 the lines held in the current batch are not printed. A release build that has to send verdicts under a stamp above their time points (relabelled) sends them and says how many batches it relabelled on stderr at the end of the run: such a verdict can follow the SETTLED line that covers it. A checks build (`--features checks`) refuses this.

- **Output File (optional):**  
  ```-o linear_out.txt```

- **Signature File (optional):**  
  ```-s data/Linear/sig.sig```

- **Tuples to Ingest Before Work Step (optional, default: 1000):**  
  ```-S 100```

- **Eager Steps (optional, stdin input, not with `-l`):**  
  ```--eager-steps```
  TimelyMon steps as soon as no further input is waiting, instead of waiting for `-S` facts or the next claim. While it keeps up, each line is processed the moment it arrives; the input that arrives while it is busy goes into the next step, at most `-S` facts. Nothing is waiting when everything that has arrived on stdin has been read; file input runs as without the flag.

- **Progress Lines (optional, stdin input, not with `-l`):**  
  ```--progress```
  After every step that took input, TimelyMon finishes processing it and prints `#progress N` on stdout, N = input lines read so far (claims, skipped and malformed lines included). An online replay that writes the input at its arrival times without waiting for answers can read from these lines when each input line has been processed. Exact with one worker.

- **Timestamp Pre-Sampling in File Mode (optional, default: 1000):**  
  ```-t 500```

- **Time Point Equals Timestamp (optional):**  
  ```--tp-eq-ts```
  The input promises that a time point's number is its timestamp and that every timestamp unit is a time point (for example a feed numbered by the second with every second populated). The trace then runs from the lowest time point that a fact line, a timestamp line, an ELAPSED claim or a WATERMARK names (`>WATERMARK w<` names w - 1, the highest time point it settles) to the highest one named, and every time point in between has its number as its timestamp: also a time point that only a claim settles and an empty one that no line names, so verdicts there are given even where the run without the flag cannot decide them. TimelyMon names the time points that join the trace together in one message, whatever their number, and the time domain ends at that highest time point, not at the last fact. Time points below the lowest one named are not part of the trace, and no verdict is given there: TRUE and `x = c` hold from the lowest named time point on, and EVENTUALLY, NEXT and NOT UNTIL hold a verdict there back until the input names that time point, or one below it, or settles it. The exception is the definition of a LETPAST, whose operators know only the time points the input named: operators inside a LETPAST definition can give verdicts below the trace (an EVENTUALLY or a NOT UNTIL with an unbounded interval, for example), and through the recursion those verdicts can change verdicts inside the trace. On `B(1,1)` at 10 and `A(1,1)` at 14, `LETPAST r(x0) = (EVENTUALLY [2,*) A(x0,x0)) OR (PREVIOUS [1,1] r(x0)) IN (B(x0,x0) AND ((NOT C(x0,x0)) SINCE [2,5] r(x0)))` gives (1) at 10, from `r` at time points below the trace. Outside LETPAST definitions, SINCE, UNTIL, their negations and aggregations, EVENTUALLY and NEXT answer timestamps by arithmetic and do not wait for them; so does a bounded ONCE over facts (and the relational connectives over them) where the formula meets its verdicts with facts, joined with them (`p AND ONCE [0,60] q`) or negated under them (`p AND NOT ONCE [0,60] q`); any other ONCE and PREVIOUS know the timestamps of the time points the input named. Fact and timestamp lines whose timestamp differs from their time point are dropped with a warning. An ELAPSED claim (`>ELAPSED tp<`) itself gives no timestamp; under the flag the time point it settles has one by the promise. A claim or a fact far from the time points named so far (an ELAPSED ten billion time points ahead, a WATERMARK far below) adds every time point in between in one message and in constant memory; what stays per time point is printing `-m 0` output and taking a verdict over such a stretch into another temporal operator or a cross product, and a LETPAST whose recursion steps through it. Not with `--merged-connectives` (exit code 2).

- **Plain Negated SINCE Under a Join (optional):**  
  ```--eager-neg-since```
  By default `B AND ((NOT A) SINCE I C)`, with B free of temporal operators and binding every variable of C, is a lazy join: each fact of B asks the negated SINCE once, at its own time point, when A, B and C are complete there, instead of the SINCE emitting every time point it holds at for every valuation of C. Complete means below the lowest time point an input can still deliver, so under `>ELAPSED<` claims a fact of B above a time point still open waits for it, and its verdict can come later than with the flag. The flag evaluates the SINCE on its own and joins its verdicts with B, for comparison; the verdicts are the same.

### Examples

**Online Monitoring:**
```sh
cat data/RV24/Linear/Linear_200.csv | ./target/release/timelymon "(ONCE[0,10] A(a,b) AND B(b,c)) AND EVENTUALLY [0,10] C(c,d)" -w 4 -m 1
```

**Offline Monitoring:**
```sh
./target/release/timelymon "(ONCE[0,10]A(a,b) AND B(b,c) AND EVENTUALLY[0,10]C(c,d))" data/RV24/Linear/Linear_200.csv -w 6 -m 0 -o output.txt
```

### Data Format

The input, a file or stdin, has one line per fact, timestamp or claim. Spaces around `,` and `=` are allowed, and a line may start with a step counter such as `12'`.

- A fact line: `<predicate>, tp=<time point>[, ts=<timestamp>][, <name>=<value>, ...]`. The values are the fact's arguments in order (their names are not used). The fact `A(5,abc)` at time point 1 with timestamp 10:
  ```A, tp=1, ts=10, x=5, y=abc```
  and `B()` at time point 0 with timestamp 0:
  ```B, tp=0, ts=0```
- A timestamp line: `tp=<time point>, ts=<timestamp>`, no predicate. It names the time point and gives it its timestamp as a fact line with `ts=` does, and adds no fact: a time point without facts is given this way, and so is the timestamp of a time point whose fact lines carry no `ts=`. Time point 2, which has no facts, with timestamp 12:
  ```tp=2, ts=12```
- `>WATERMARK w<` settles every time point below `w`: no line at them follows.
- `>ELAPSED tp<` settles time point `tp`. The claim gives no timestamp.

Every time point gets a timestamp, from a fact line with `ts=` or from a timestamp line, before a claim settles it; its facts may come first, without `ts=`, and a later line of it, a fact line with `ts=` or a timestamp line, gives the timestamp, in a file as on stdin. A time point has one timestamp: every line that gives one gives the same (the first one given counts). Timestamps do not decrease along time points (a decrease is reported on stderr). A fact or timestamp line at a time point a claim already settled is dropped with a warning on stderr. Lines that do not parse are reported on stderr and skipped. In a file, `>ELAPSED tp<` claims are ignored with a warning: they are read on stdin only.


## Running the RV 24 Evaluation
### Navigate into the folder
Navigate to the `PATH_TO_PROJECT/timelymon/`


## Create Data Sets
Navigate to the `PATH_TO_PROJECT/timelymon/data/RV24/` folder and execute the following command to create the test data sets:
```sh
python3 script.py 50 500
```

## Setup
Specify the path to your MonPoly installation in the `PATH_TO_PROJECT/timelymon/src/bin/rv24.rs` file by editing the constant:
```rust
const PATH_TO_MONPOLY: &str = "PATH_TO_MONPOLY/monpoly/monpoly";
```

## Experiment Settings
Important: the project needs to be recompiled after each change made in the source file.
```sh
cargo build -r && ./target/release/rv24
```
Running all experiments at once can be time intensive. The experiments can be configured by changing the following variables:

- `let policys = ...` (Vector of Tuples)
  - The name of the policies/formulas, the policies and the folder the data.

- `let functions = ...` (Vector of Input Modes)
  - The input order of the data for TimelyMon. The data for MonPoly and VeriMon is in order by default.

- `let data_specs = ...` (Vector of Integers)
  - The number of time points in the data sets.

- `let num_workers = ...` (Vector of Integers)
  - The number of parallel workers TimelyMon uses. The number of workers should be less or equal to the number of physical P-cores to effectively utilize parallelism. Once the number of workers exceeds the physical P-cores, the parallelism switches to concurrency.

- `let num_runs = ...` (Integer)
  - The number of runs the average time is calculated over.

- `let include_verimon = ...` (bool)
  - The flag disables the evaluation of the tool VeriMon that can get substantially slow on formulas such as Negated Triangle for data set sizes over 200.

The experiments can be configured by commenting out input methods and/or formulas with `//` for a single line or `/* */` for multiple lines. The number of data sets and respective time points can be specified as a vector, a valid data set is any number `x*50 ∈ [1, 10]`.

## Interpret Results
The results of a single experiment will be displayed as a tuple with five values:
1. The Formula name.
2. The number of time points, and each time point consists of 1000 events.
3. The tool name (MonPoly, VeriMon, and TimelyMon including the respective input mode).
4. The number of workers.
5. The time in microseconds.

### Examples
```text
("Linear", 250, "Timely_in_order", 1, 2240074)
```
TimelyMon with the in-order input method used approximately 2.24 seconds with one worker on the linear three-way pattern.

A complete experiment looks as follows:
```text
("Linear", 250, "Timely_in_order", 1, 2240074)
("Linear", 250, "Timely_in_order", 6, 1437388)
("Linear", 250, "Timely_reverse", 1, 2289032)
("Linear", 250, "Timely_reverse", 6, 1328551)
("Linear", 250, "Timely_out_order", 1, 2605164)
("Linear", 250, "Timely_out_order", 6, 1426758)
("Linear", 250, "Timely_out_order_tuple", 1, 4550207)
("Linear", 250, "Timely_out_order_tuple", 6, 2418069)
("Linear", 250, "Timely_delay", 1, 2540601)
("Linear", 250, "Timely_delay", 6, 1420573)
("Linear", 250, "MonPoly", 1, 3539973)
("Linear", 250, "VeriMon", 1, 2043891)
```

## Appendix: Settings to Reproduce Figures
### Figure 3a
```rust
    let policys = [
        /*("Triangle_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(y,z)) AND C(z,x))".to_string(), "Triangle"),
        ("Star_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(x,z)) AND C(x,y))".to_string(), "Star"),
        ("Triangle_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(y,z)) AND C(z,x))".to_string(), "Triangle"),
        ("Star_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(x,z)) AND C(x,y))".to_string(), "Star"),
        ("Linear", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,7] C(c,d))".to_string(), "Linear"),*/
        ("Negated_Triangle", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (NOT EVENTUALLY[0,7] C(c,a))".to_string(), "Negated_Triangle"),
        /*("Star", "((ONCE[0,7] A(a,b)) AND B(a,c)) AND (EVENTUALLY[0,7] C(a,d))".to_string(), "Star"),
        ("Triangle", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY[0,7] C(c,a))".to_string(), "Triangle"),*/
    ];

    let functions : Vec<(String, InputMode)> = vec![
        ("Timely_in_order".to_string(), InOrder),
        /*("Timely_reverse".to_string(), Reverse),
        ("Timely_out_order".to_string(), OooEpoch),
        ("Timely_out_order_tuple".to_string(), OooTuple),*/
        ("Timely_delay".to_string(), Delay)
    ];

    let data_specs = vec![50, 100, 150, 200, 250, 300, 350, 400, 450, 500];
    let num_workers = vec![1, 6];
    let num_runs = 5;
    let include_verimon = false;
```

### Figure 3b
```rust
let policys = [
        /*("Triangle_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(y,z)) AND C(z,x))".to_string(), "Triangle"),
        ("Star_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(x,z)) AND C(x,y))".to_string(), "Star"),
        ("Triangle_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(y,z)) AND C(z,x))".to_string(), "Triangle"),
        ("Star_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(x,z)) AND C(x,y))".to_string(), "Star"),
        ("Linear", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,7] C(c,d))".to_string(), "Linear"),
        ("Negated_Triangle", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (NOT EVENTUALLY[0,7] C(c,a))".to_string(), "Negated_Triangle"),*/
        ("Star", "((ONCE[0,7] A(a,b)) AND B(a,c)) AND (EVENTUALLY[0,7] C(a,d))".to_string(), "Star"),
        /*("Triangle", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY[0,7] C(c,a))".to_string(), "Triangle"),*/
    ];

let functions: Vec<(String, InputMode)> = vec![
    ("Timely_in_order".to_string(), InOrder),
    // ("Timely_reverse".to_string(), Reverse),
    // ("Timely_out_order".to_string(), OooEpoch),
    // ("Timely_out_order_tuple".to_string(), OooTuple),
    ("Timely_delay".to_string(), Delay)
];

let data_specs = vec![50, 100, 150, 200, 250, 300, 350, 400, 450, 500];
let num_workers = vec![1, 6];
let num_runs = 5;
let include_verimon = true;
```

### Figure 4a
```rust
let policys = [
        /*("Triangle_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(y,z)) AND C(z,x))".to_string(), "Triangle"),
        ("Star_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(x,z)) AND C(x,y))".to_string(), "Star"),
        ("Triangle_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(y,z)) AND C(z,x))".to_string(), "Triangle"),
        ("Star_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(x,z)) AND C(x,y))".to_string(), "Star"),*/
        ("Linear", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,7] C(c,d))".to_string(), "Linear"),
        /*("Negated_Triangle", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (NOT EVENTUALLY[0,7] C(c,a))".to_string(), "Negated_Triangle"),
        ("Star", "((ONCE[0,7] A(a,b)) AND B(a,c)) AND (EVENTUALLY[0,7] C(a,d))".to_string(), "Star"),
        ("Triangle", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY[0,7] C(c,a))".to_string(), "Triangle"),*/
    ];

let functions: Vec<(String, InputMode)> = vec![
    ("Timely_in_order".to_string(), InOrder),
    ("Timely_reverse".to_string(), Reverse),
    ("Timely_out_order".to_string(), OooEpoch),
    ("Timely_out_order_tuple".to_string(), OooTuple),
    ("Timely_delay".to_string(), Delay)
];

let data_specs = vec![250];
let num_workers = vec![1, 2, 4, 6];
let num_runs = 5;
let include_verimon = true;
```

### Figure 4b
To reproduce the Figure of 4b and the Table run for Triangle:
```sh
cargo build -r && ./target/release/count_output data/RV24/Triangle/Triangle_250.csv data/RV24/Triangle/Triangle_250.verimon data/RV24/sig.sig data/RV24/Triangle_OAH.mfotl -w 6
```
and for Star:
```sh
cargo build -r && ./target/release/count_output data/RV24/Star/Star_250.csv data/RV24/Star/Star_250.verimon data/RV24/sig.sig data/RV24/Star_OAH.mfotl -w 6
```

### Case Study
The API is queried (```curl```) condensed to the reduced format (```grep``` and ```sed```) and parsed (```jq```) to contain the relevant fields. The last step rewrites the JSON-object into the compatible csv-format (```python3 case_study.py```) before being piped into the monitor (```./target/release/timelymon```). The API has an enforced time limit and will close the connection after approximately 15 minutes. It is possible that the 15 minute window does not contain a violation of the policy and therefore no output.
```sh
curl -s  https://stream.wikimedia.org/v2/stream/recentchange |  grep data | sed "s/^data: //g" | jq -cM '{ts: .timestamp, user: .user, bot: .bot, type: .type}' | python3 case_study.py log 60 | ./target/release/timelymon data/RV24/Wikimedia.mfotl -w 6 -m 1 -S 1
```