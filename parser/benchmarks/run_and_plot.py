#!/usr/bin/env python

# Import the necessary packages and modules
import subprocess
import matplotlib.pyplot as plt
import numpy as np

print("Finished running experiment.")

rates = [1000, 10000, 100000]
workers = [1, 2, 4, 8]

for r in rates:
    for w in workers:
        print("./run.sh -r " + str(r) + " -w " + str(w) + " -p 'commit(x, y)' -f five_hours")

# Prepare the data
x = [0, 10, 5, 30, 2]
y = [0, 1, 2, 3, 4]
# Plot the data
plt.plot(x, y, label='linear')
plt.plot(y, x, label='reversed')

# Add a legend
plt.legend()

# Show the plot
plt.show()
