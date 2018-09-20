import sys
import random

src_filepath = sys.argv[1]
dst_filepath = sys.argv[2]
rate = int(sys.argv[3])

counter = 0
tp = 0
ts = 120
dst_file = open(dst_filepath, 'a')

open(dst_filepath, "w")
with open(src_filepath, 'r') as f:
    for line in f.readlines():
        _,_,event = line.split(" ")
        dst_file.write(str(tp) + " " + str(ts) + " " + event)
        counter+=1
        if counter == rate:
            counter = 0
            tp +=1
            ts += random.randint(0,3)
