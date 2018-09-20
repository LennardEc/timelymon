#!/usr/bin/env python
import matplotlib.pyplot as plt
import numpy as np
import sys
import os

results_file_path = sys.argv[1]
experiment_name = results_file_path.split("/")[-1][:-4]
print(experiment_name)

dir_path = os.path.dirname(os.path.abspath(__file__))
markers=["s","^", "o", "v", "<", ">", "*", "x", "D"]
i = 0

def plot_policy_results(name, ws, ls):
    global i

    x_axis = range(len(ws))
    x_axis_names = ws
    y_axis = []
    for l in ls:
        y_axis.append(l/1000)
    
    # Plot the data
    number = name.split(":")[0]
    plt.plot(x_axis, y_axis, label="Policy " + str(number), marker=markers[i], markersize=5, linewidth=1)
    i += 1
    plt.xticks(x_axis, x_axis_names)

with open(results_file_path) as f:
    policy_name = ""
    workers = []
    latencies = []
    
    results_line = False
    for line in f.readlines():
        results_line = not results_line
        if not results_line:
            continue

        l = line.strip()
        name, w, src, latency = l.split(",")
        
        if policy_name == "":
            policy_name = name

        if name != policy_name:
            plot_policy_results(policy_name, workers, latencies)
            
            policy_name = name
            workers = []
            rates = []
            latencies = []

        workers.append(int(w))
        latencies.append(int(latency))
    plot_policy_results(policy_name, workers, latencies)

    plt.xlabel("Number of Timely workers")
    plt.ylabel("Median latency per epoch (sec)")
    
    # Add a legend
    plt.legend()
    
    # Show the plot
    plot_figure_name = dir_path + "/plots/" + experiment_name + ".png"
    plt.savefig(plot_figure_name, bbox_inches="tight")
    plt.show()
