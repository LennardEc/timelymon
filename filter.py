import sys

def filter_lines(input_file, output_file):
    # Open the input file in read mode and output file in write mode
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for lines in infile:
            # Strip the line to remove any leading/trailing whitespace
            lines = lines.split(' ')
            tp = lines.pop(0)

            prefix = 'P4'

            for line in lines:
                # Check if the line starts with 'C'
                if line.startswith(prefix):
                    try:
                        # Extract the integer values inside the parentheses
                        values = line.split('(')
                        values.pop(0)

                        to_write = []
                        for val in values:
                            val = val.rstrip(';)\n')
                            x0, x1 = map(int, val.split(','))
                            if (x0==491907409 and x1==578331144) or (x0==553383496 and x1==553383496):
                                to_write.append(val)

                        if to_write:
                            res_line = tp + " " + prefix
                            print(res_line)
                            for to in to_write:
                                res_line += "(" + to + ")"
                            outfile.write(res_line + '\n')
                    except (ValueError, IndexError):
                        print("   failed")
                    # If there's a parsing error, skip the line
                        continue
                else:
                    # If the line does not start with 'C', write it to the output file unchanged
                    outfile.write(tp + " " + line + '\n')

def filter_lines_csv(input_file, output_file):
    print(input_file)
    # Open the input file in read mode and output file in write mode
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            # Check if the line starts with 'C'
            if "'" in line:
                line = line.split("'")[1]

            if line.startswith('P7'):
                # Parse the line using basic string operations
                try:
                    # Extract key-value pairs by splitting and stripping
                    parts = line.strip().split(',')
                    
                    # Extract the x0 and x1 values by splitting
                    x0 = int(parts[3].split('=')[1].strip())
                    x1 = int(parts[4].split('=')[1].strip())
                    #x2 = int(parts[5].split('=')[1].strip())
                    
                    # Int(256460190), Int(2)
                    if (x0==491907409 and x1==578331144) or (x0==553383496 and x1==553383496):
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
    input_file = "verimon_{}_50".format(file)
    output_file = "verimon_{}_50_f".format(file)
    filter_lines(input_file, output_file)

    if "md" in file: 
        input_file = "{}_50.csv".format(file)
        output_file = "data/Negated_Triangle/{}.csv".format(file)
    else:
        input_file = "wm_{}_50.csv".format(file)
        output_file = "wm_{}_50_f.csv".format(file)
    
    filter_lines_csv(input_file, output_file)