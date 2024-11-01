def remove_lines_starting_with_C(input_file, output_file):
    # Read the file content
    with open(input_file, 'r') as file:
        lines = file.readlines()

    # Filter out lines that start with 'C'
    filtered_lines = [line for line in lines if not line.startswith('C')]

    # Write the filtered lines back to a new file
    with open(output_file, 'w') as file:
        file.writelines(filtered_lines)

# Replace 'input.txt' with the path to your input file and 'output.txt' with your desired output file path.
remove_lines_starting_with_C('reorder_epoch_50K50TS.csv', 'reorder_epoch_50K50TS.csv')
