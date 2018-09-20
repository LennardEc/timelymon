#!/usr/bin/env python
import matplotlib.pyplot as plt
from pylab import *
import numpy as np
import sys
import os

input_file = sys.argv[1]
experiment_name = input_file.split('/')[-1][:-4]

dir_path = os.path.dirname(os.path.abspath(__file__))
results_file_path = dir_path + "/results/" + "cdf_" + experiment_name + ".csv"

def plot_policy_results(name, ls):
    freqs = dict()
    for l in ls:
        freqs.setdefault(l, 0)
        freqs[l] += 1

    tuples = list(freqs.items())
    tuples.sort(key=lambda x: x[0])
    latencies, frequencies = list(zip(*tuples))

    CY = np.cumsum(frequencies)

    p = 1.0 / CY[-1]
    new_name = name.split(":")[0]
    plt.plot(latencies, CY*p, label="Policy " + new_name)
    ax = plt.gca()
    ax.set_xscale('log')

with open(input_file) as f:
    flag = True
    lines = f.readlines()
    for i in range(6, len(lines), 16):
        print(lines[i])

        name = lines[i].split(',')[0]
        #if name == "9: ins-upd-temporal":
        #    break
        line = lines[i+1]
        args = line.strip().split(",")
        
        latencies = map(lambda x: int(x), args)
        
        plot_policy_results(name, latencies)

    # Name the axes
    plt.ylabel("cdf")
    plt.xlabel("latency (msec)")
 
    # Add a legend
    plt.legend()

    # Show the plot
    plot_figure_name = dir_path + "/plots/" + experiment_name + ".png"
    plt.savefig(plot_figure_name, bbox_inches="tight")
    plt.show()
