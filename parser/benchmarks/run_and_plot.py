#!/usr/bin/env python

# Import the necessary packages and modules
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

import subprocess
import numpy as np
import os

policy="~(script_end(script)->script_start(script)) && Edb.(Ex.~(Ey.insert(name, db, x, y) -> update(name,db, x, y)))"
plot_workers = [1, 2, 3, 4, 5, 6]
rates = [100000]
workers = [1, 2, 4, 8, 16, 32]
input_file = "one_day"

latencies = []
dir_path = os.path.dirname(os.path.abspath(__file__))
result_file_path = dir_path + "/output/result.txt"

results_dir = dir_path + "/results/"

name_no_extension = "workers_experiment_" + input_file
f = open(results_dir + name_no_extension + "_results.txt", "w+")

for w in workers:
    r = rates[0]
    command = dir_path + "/run.sh -r " + str(r) + " -w " + str(w) + " -p '" + policy + "' -f " + input_file
    print(command)
    subprocess.call(command, shell=True)
    
    latency = int(open(result_file_path).readline().strip())
    latencies.append(latency)
    print(latency)
    f.write(command + "\n")
    f.write(policy + "," + str(r) + "," + str(w) + "," + input_file + "," + str(latency));

f.close()

# Plot the data
plt.plot(plot_workers, latencies, label=policy, marker='o', markersize=5, linewidth=1)
plt.xticks(plot_workers, workers)

# Add a legend
plt.legend()

# Save the plot
plot_dir = dir_path + "/plots/"
plot_figure_name = plot_dir + name_no_extension + ".jpg"
plt.savefig(plot_figure_name)

