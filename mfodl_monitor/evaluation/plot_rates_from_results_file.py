#!/usr/bin/env python
import matplotlib.pyplot as plt
import numpy as np
import sys
import os

results_file_path = sys.argv[1]
experiment_name = results_file_path.split("/")[-1][:-4]

dir_path = os.path.dirname(os.path.abspath(__file__))
names = []

for x in range(3, 7):
    names.append("$10^{" + str(x) + "}$")
names.append("$5x10^{6}$")
names.append("$10^{7}$")
names.append("$2x10^{7}$")
names.append("$5x10^{7}$")

markers=["s","^", "o", "v", "<", ">", "*", "x", "D"]
i = 0

def plot_policy_results(name, ls):
    if not name:
        return

    global i
    y_axis = names
    x_axis = []
    for l in ls:
        x_axis.append(int(l)/1000)
    y_axis = y_axis[:len(x_axis)]
    
    # Plot the data
    number = name.split(":")[0]
    print(x_axis)
    print(y_axis)
    plt.plot(x_axis, y_axis, label="Policy " + str(number), marker=markers[i], markersize=5, linewidth=1)
    plt.yticks(y_axis, names)
    
    i += 1

with open(results_file_path) as f:
    results_line = False
    policy_name = None
    latencies = []
    for line in f.readlines():
        results_line = not results_line
        if not results_line:
            continue

        args = line.split(",")
        new_policy_name = args[0]
        if new_policy_name != policy_name:
            plot_policy_results(policy_name, latencies)
            policy_name = new_policy_name
            latencies = []

        latency = args[3]

        latencies.append(int(latency))
    plot_policy_results(policy_name, latencies)

    plt.ylabel("Events per timepoint/epoch")
    plt.xlabel("Median latency per epoch (sec)")
    
    # Add a legend
    plt.legend()
    
    # Show the plot
    plot_figure_name = dir_path + "/plots/" + experiment_name + ".png"
    plt.savefig(plot_figure_name, bbox_inches="tight")
    plt.show()
