#!/usr/bin/env python3
import subprocess
import os

# Base paths
base_dir = "/Users/krq770/CLionProjects/timelymon"
data_dir = os.path.join(base_dir, "data/DSP")
binary = os.path.join(base_dir, "target/release/timelymon")

# The formula
formula = 'EVENTUALLY [0,7] (EVENTUALLY [0,7] (EVENTUALLY [0,7] (EVENTUALLY [0,7] (EVENTUALLY [0,7]  B(x,y)))))'

# File sizes (100K, 200K, ... 1000K)
sizes = [f"{i}K" for i in range(100, 1100, 100)]
num_runs = 3

# Output log file
log_path = os.path.join(base_dir, "timelymon_full_output.txt")

with open(log_path, "w") as log:
    for size in sizes:
        csv_path = os.path.join(data_dir, f"{size}.csv")
        print(f"\n📂 Running experiments on {csv_path}")
        log.write(f"\n===== {size}.csv =====\n")

        for run in range(1, num_runs + 1):
            print(f"▶ Run {run} for {size}.csv ...")
            log.write(f"\n--- Run {run} ---\n")

            cmd = f'/usr/bin/time -l "{binary}" "{formula}" "{csv_path}" -w 1 -m 3'

            # Run and capture full output
            process = subprocess.Popen(
                cmd, shell=True,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )
            stdout, stderr = process.communicate()

            # Write both streams
            log.write("STDOUT:\n" + stdout + "\n")
            log.write("STDERR:\n" + stderr + "\n")

            # Also print to console
            print(stdout)
            print(stderr)

            print(f"✅ Finished run {run} for {size}.csv")

print(f"\n🎉 All experiments done.")
print(f"🧾 Full logs saved to: {log_path}")
