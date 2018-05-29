#!/bin/bash
cd ./src/
a=""
while true; do
		b=""
		for f in $(find . -type f -name "[a-z]*"); do
			b=$b$(cat $f)
		done
		if [ "$a" != "$b" ]
		then
			a=$b
	    	clear
			just test
		fi
	    sleep 1
done
