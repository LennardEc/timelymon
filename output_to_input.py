# load lhs and parse all tuples to csv
import re

csv_data = []
verimon_data = []

for pred_name in ["lhs", "rhs"]:
    with open("{}.txt".format(pred_name), 'r') as infile: #, open(output_file, 'w') as outfile:
        for line in infile:
            raw = line.split(':')
            raw_tp_ts = raw[0]
            raw_tuples = raw[1]

            raw_tp_ts = (raw_tp_ts.lstrip("@")).split("(time point ")
            ts = raw_tp_ts[0].rstrip(" ")
            tp = raw_tp_ts[1].rstrip(")\n ")

            verimon_string = "@" + ts + " " + pred_name + raw_tuples.replace(" ", "")
            verimon_data.append(verimon_string)

            for raw_tup in [raw_tup for raw_tup in raw_tuples.split(" ") if raw_tup not in ["", "\n"]]:
                raw_tup = raw_tup.lstrip("(").rstrip(")")
                vals = raw_tup.split(",")

                csv_string = pred_name + "," + "tp=" + tp + ", ts=" + ts
                if vals:
                    i = 0
                    for v in vals:
                        csv_string += ", "
                        csv_string += "x" + str(i) + "=" + v
                        i += 1
                csv_string += "\n"
                csv_data.append(csv_string)
def extract_number_regex(s):
    """Extract number using regular expression"""
    match = re.search(r'@(\d+)', s)
    if match:
        return int(match.group(1))
    return 0

aggr = dict()
for line in verimon_data:
    tp = extract_number_regex(line)
    if tp in aggr:
        aggr[tp].append(line)
    else:
        aggr[tp] = [line]

merged_verimon_data = []
for (key, val) in aggr.items():
    if len(val) > 1:
        new_line = val[0]
        for i in range(1, len(val)):
            val_line = val[i]
            res = val_line.split(" ")[1]
            new_line += res
        merged_verimon_data.append(new_line)
    else:
        merged_verimon_data.append(val[0])

merged_verimon_data = sorted(merged_verimon_data, key=extract_number_regex)

for (data, output_file) in [(csv_data, "in_out.csv"), (merged_verimon_data, "in_out_verimon")]:
    with open(output_file, 'w') as outfile:
        for d in data:
            outfile.write(d)
