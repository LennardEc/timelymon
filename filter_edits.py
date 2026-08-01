import sys

def filter_edits(input_file, output_file):
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        for line in infile:
            if line.startswith('edit'):
                outfile.write(line)

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python filter_edits.py <input_file> <output_file>")
        sys.exit(1)
    filter_edits(sys.argv[1], sys.argv[2])
