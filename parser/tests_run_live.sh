#!/bin/bash
cd ./src/
a=""
while true; do
		b=""
		b=$(cat ./lib.rs)
		if [ "$a" != "$b" ]
		then
			a=$b
	    	clear
	        RUSTFLAGS=-Awarnings cargo test
		fi
	    sleep 1
done
