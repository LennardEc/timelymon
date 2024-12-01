import re
import sys

input_file  = sys.argv[1]
output_file = sys.argv[2]
guard       = sys.argv[3]
cut_off     = int(sys.argv[4])

def is_match(s):
    match = (re.findall(r'\[.*?\]', s)[0] == guard)
    non_empty = len([x for x in (s.split("\n")) if x]) > 1
    return match and non_empty

with open(input_file, "r") as in_file, open(output_file, 'w') as outfile:
    chunk = ""
    for line in in_file.readlines()[cut_off:]:
        if line != "\n":
            chunk += line
        else:
            if ("@" in chunk) and is_match(chunk):
                chunk+="\n\n"
                outfile.write(chunk)
            chunk = ""