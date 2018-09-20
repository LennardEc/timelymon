#!/usr/bin/env python
import matplotlib.pyplot as plt
import numpy as np
import sys
import os

results_file_path = sys.argv[1]
experiment_name = results_file_path.split("/")[-1][:-4]

dir_path = os.path.dirname(os.path.abspath(__file__))

def plot_policy_results(ls):
    y_axis = []
    for l in ls:
        y_axis.append(int(l)/1000)
    x_axis = range(1, 7)
    
    # Plot the data
    plt.plot(x_axis, y_axis, label="Policy 9", markersize=5, linewidth=1)

with open(results_file_path) as f:
    results_line = False
    latencies = []
    lines = f.readlines()
    for i in range(0, len(lines)):
        results_line = not results_line
        if not results_line:
            continue
        
        line = lines[i]
        if line.split(',')[2].split('_')[2] != "1000000":
            continue
        
        args = line.split(",")
        latencies.append(int(args[3]))

    print(latencies)
    plot_policy_results(latencies)

    plt.ylabel("Median latency per epoch (sec)")
    plt.xlabel("Window size")
    
    # Add a legend
    plt.legend()
    
    # Show the plot
    plot_figure_name = dir_path + "/plots/" + experiment_name + ".png"
    plt.savefig(plot_figure_name, bbox_inches="tight")
    plt.show()
