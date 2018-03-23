#!/bin/bash
cd $1
a=""
while true; do
		b=`cat ./src/main.rs`
		if [ "$a" != "$b" ]
		then
			a=$b
	    	clear
	        RUSTFLAGS=-Awarnings cargo $2
		fi
	    sleep 1
done
