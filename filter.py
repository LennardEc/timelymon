import sys

#todo refactor, merge with restore
def filter_lines(input_file, output_file):
    # Open the input file in read mode and output file in write mode
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            # Strip the line to remove any leading/trailing whitespace
            line = line.strip()
            
            # Check if the line starts with 'C'
            if line.startswith('B'):
                try:
                    # Extract the integer values inside the parentheses
                    prefix, values = line.split('(')
                    values = values.rstrip(')')  # Remove the trailing ')'
                    x0, x1 = map(int, values.split(','))  # Split and convert to integers
                    # Int(288231782), Int(33)
                    if x1==2: #x0==256460190 and x1==2: #x0==288231782 and x1==33:
                        # Write the line to the output file if conditions are met
                        outfile.write(line + '\n')
                except (ValueError, IndexError):
                    # If there's a parsing error, skip the line
                    continue
            else:
                # If the line does not start with 'C', write it to the output file unchanged
                outfile.write(line + '\n')

def filter_lines_csv(input_file, output_file):
    # Open the input file in read mode and output file in write mode
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            # Check if the line starts with 'C'
            if "'" in line:
                line = line.split("'")[1]

            if line.startswith('B'):
                # Parse the line using basic string operations
                try:
                    # Extract key-value pairs by splitting and stripping
                    parts = line.strip().split(',')
                    
                    # Extract the x0 and x1 values by splitting
                    x0 = int(parts[3].split('=')[1].strip())
                    x1 = int(parts[4].split('=')[1].strip())
                    #x2 = parts[5].split('=')[1].strip()
                    
                    # Int(256460190), Int(2)
                    if x1==2: #x0==256460190 and x1==2: #x0==288231782 and x1==33: #x0 == 930214420 and x1 == 12:
                        # Write the line to the output file if conditions are met
                        outfile.write(line)
                except IndexError:
                    # If there is a parsing error, skip the line
                    continue
            else:
                outfile.write(line)

def restore(input_file, output_file):
    # Open the input file in read mode and output file in write mode
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            outfile.write(line)

mode = sys.argv[1].lower() == 'restore'
file = sys.argv[2]

if mode:
    input_file = "data/Negated_Triangle/Bverimon_50K"
    output_file = "data/Negated_Triangle/verimon_50K"
    restore(input_file, output_file)

    if "md" in file: 
        input_file = "data/Negated_Triangle/B{}.csv".format(file)
        output_file = "data/Negated_Triangle/{}.csv".format(file)
    else:
        input_file = "data/Negated_Triangle/B{}50K50TS.csv".format(file)
        output_file = "data/Negated_Triangle/{}50K50TS.csv".format(file)
    
    restore(input_file, output_file)
else:
    # Example usage
    input_file = "data/Negated_Triangle/Bverimon_50K"
    output_file = "data/Negated_Triangle/verimon_50K"
    filter_lines(input_file, output_file)

    if "md" in file: 
        input_file = "data/Negated_Triangle/B{}.csv".format(file)
        output_file = "data/Negated_Triangle/{}.csv".format(file)
    else:
        input_file = "data/Negated_Triangle/B{}50K50TS.csv".format(file)
        output_file = "data/Negated_Triangle/{}50K50TS.csv".format(file)
    
    filter_lines_csv(input_file, output_file)