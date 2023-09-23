import sys

f = sys.argv[1]

def parse_tp(line):
  line.strip()
  lines = line.split(",")
  tp = lines[1].split("=")
  return int(tp[1])

def write_file(data, name):
  with open(name + file_name, "w") as f:
    for d in data:
      f.write(d)


new_file_content = []
for line in open(f):
  new_file_content.append(line)


segment_tp = parse_tp(new_file_content[0])
segements = []
for line in new_file_content:
  if segment_tp == parse_tp(line):
    segements.append(line)
  else:
    segements.append(">WATERMARK " + str(segment_tp) + "<\n")
    segment_tp = parse_tp(line)
    segements.append(line)  


out = open("wm" + f, "w")
out.writelines(segements)
