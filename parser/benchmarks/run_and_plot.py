#!/usr/bin/env python

# Import the necessary packages and modules
import subprocess
import matplotlib.pyplot as plt
import numpy as np
import os

policy="'commit(x,y)'"
rates = [1000, 10000, 100000]
workers = 2
input_file = "one_hour"

latencies = []
dir_path = os.path.dirname(os.path.abspath(__file__))
result_file_path = dir_path + "/output/result.txt"

for r in rates:
    command = dir_path + "/run.sh -r " + str(r) + " -w " + str(workers) + " -p " + policy + " -f " + input_file
    subprocess.call(command, shell=True)
    
    latency = int(open(result_file_path).readline().strip())
    latencies.append(latency)

# Prepare the data
x = [0, 10, 5, 30, 2]
y = [0, 1, 2, 3, 4]
# Plot the data
plt.plot(rates, latencies, label=policy)

# Add a legend
plt.legend()

# Show the plot
plot_dir = dir_path + "/plots/"
plot_figure_name = plot_dir + str(policy) + "_w" + str(workers) + "_" + input_file + ".png"
plt.savefig(plot_figure_name)
