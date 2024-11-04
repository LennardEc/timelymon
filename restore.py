def filter_lines(input_file, output_file):
    # Open the input file in read mode and output file in write mode
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            outfile.write(line)

# Example usage
#input_file = "data/Negated_Triangle/BackUP_reorder_epoch_50K50TS.csv"  # Path to your input file
input_file = "data/Negated_Triangle/Bverimon_50K"
output_file = "data/Negated_Triangle/verimon_50K"
filter_lines(input_file, output_file)

input_file = "data/Negated_Triangle/Breorder_tuple_50K50TS.csv"
output_file = "data/Negated_Triangle/reorder_tuple_50K50TS.csv"
filter_lines(input_file, output_file)