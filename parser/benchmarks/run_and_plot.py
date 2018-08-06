#!/usr/bin/env python

# Import the necessary packages and modules
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

import subprocess
import numpy as np
import os

def get_policies(file_name):
    policies = []

    policies_file = open(file_name, "r")
    for p in policies_file:
        if p == '\n':
            break
        name,policy = p.split(',', 1)
        policies.append((name, policy))

    return policies

dir_path = os.path.dirname(os.path.abspath(__file__))

policies = get_policies(dir_path + "/policies.txt")
plot_rates = [1, 2, 3, 4, 5, 6]
rates = [100000]
workers = [1, 2, 4, 8, 16, 32]
input_file = "five_hours"

results_dir = dir_path + "/results/"

name_no_extension = "all_policies_100000_rate_changing_workers_" + input_file
result_file_path = dir_path + "/output/" + name_no_extension + ".out"

f = open(results_dir + name_no_extension + "_results.txt", "w+")

r = rates[0]
for (name, p) in policies:
    latencies = []
    for w in workers:
        command = dir_path + "/run.sh -r " + str(r) + " -w " + str(w) + " -p \"" + p + "\" -f " + input_file + " -v" + " -o" + result_file_path
        subprocess.call(command, shell=True)
        
        latency = int(open(result_file_path).readline().strip())
        latencies.append(latency)
        print(latency)
        f.write(name + "," + str(r) + "," + str(w) + "," + input_file + "," + str(latency) + "\n");
    # Plot the data
    plt.plot(plot_rates, latencies, label=name, marker='o', markersize=5, linewidth=1)
    plt.xticks(plot_rates, rates)
    latencies = []

f.close()


# Add a legend
plt.legend()

# Save the plot
plot_dir = dir_path + "/plots/"
plot_figure_name = plot_dir + name_no_extension + ".png"
plt.savefig(plot_figure_name)

