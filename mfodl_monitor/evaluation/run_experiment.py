#!/usr/bin/env python

# Import the necessary packages and modules
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

import subprocess
import numpy as np
import os
import sys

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

policies = get_policies(dir_path + "/policies_run.txt")
results_dir = dir_path + "/results/"
name_no_extension = "window_sizes_experiment"
result_file_path = dir_path + "/output/" + name_no_extension + ".out"
save_to = results_dir + name_no_extension + "_results.txt"
w = 31
open(save_to, 'w').close()
for (name, p) in policies:
    input_file = "../data/twenty_million_1000000"
    command = dir_path + "/run_release.sh " + " -w " + str(w) + " -p \"" + p + "\" -Benchmark_10K " + input_file + " -v -o " + result_file_path + " -n \"" + name + "\""
    subprocess.call(command, shell=True)
    
    file_with_recorded_results = open(result_file_path)
    latency = int(file_with_recorded_results.readline().strip())
    all_recorded_latencies = file_with_recorded_results.readline().strip()
    print(latency)
    
    f = open(save_to, "a")
    f.write(name + "," + str(w) + "," + input_file + "," + str(latency) + "\n");
    f.write(all_recorded_latencies + "\n")
    f.close()

print("Result saved to " +  save_to + "\n")
