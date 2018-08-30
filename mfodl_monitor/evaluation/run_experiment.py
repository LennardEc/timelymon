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

policies = get_policies(dir_path + "/policies_run.txt")
workers = [1, 2, 4, 8, 16, 32]
input_file = "forty_million_touched_tp"

results_dir = dir_path + "/results/"
w = str(workers[0])
if len(workers) > 1:
    w = "changing"
name_no_extension = "workers_experiment_" + w + "_w_"+ input_file
result_file_path = dir_path + "/output/" + name_no_extension + ".out"
save_to = results_dir + name_no_extension + "_results.txt"

open(save_to, 'w').close()
for (name, p) in policies:
    latencies = []

    for w in workers:
        command = dir_path + "/run_release.sh " + " -w " + str(w) + " -p \"" + p + "\" -f " + input_file + " -v -o " + result_file_path + " -n \"" + name + "\""
        subprocess.call(command, shell=True)
        
        file_with_recorded_results = open(result_file_path)
        latency = int(file_with_recorded_results.readline().strip())
        all_recorded_latencies = file_with_recorded_results.readline().strip()
        latencies.append(latency)
        print(latency)
        
        f = open(save_to, "a")
        f.write(name + "," + str(w) + "," + input_file + "," + str(latency) + "\n");
        f.write(all_recorded_latencies + "\n")
        f.close()
    
    latencies = []

print("Result saved to " +  save_to + "\n")
