#!/usr/bin/env python3
import os

input_file = "/Users/krq770/CLionProjects/timelymon/data/Large/wm1000K1000TS.txt"
output_dir = "/Users/krq770/CLionProjects/timelymon/data/DSP"

os.makedirs(output_dir, exist_ok=True)

# Thresholds in number of data lines
thresholds = [i * 100_000 for i in range(1, 11)]

# We will accumulate all lines read so far
all_lines = []
data_count = 0
block_line_count = 0
block_lines = []
current_threshold_index = 0

with open(input_file, "r") as infile:
    for line in infile:
        block_lines.append(line)
        block_line_count += 1

        # Every 1001 lines = one block (1000 data + 1 watermark)
        if block_line_count == 1001:
            all_lines.extend(block_lines)
            data_count += 1000
            block_lines = []
            block_line_count = 0

            # If we reached the next threshold
            while (current_threshold_index < len(thresholds)
                   and data_count >= thresholds[current_threshold_index]):
                outfile_name = os.path.join(
                    output_dir,
                    f"{thresholds[current_threshold_index]//1000}K.csv"
                )
                with open(outfile_name, "w") as out:
                    out.writelines(all_lines)
                print(f"✅ Created {thresholds[current_threshold_index]//1000}K.csv "
                      f"with {data_count} data lines (cumulative).")
                current_threshold_index += 1

print("🎉 Done splitting the file.")
