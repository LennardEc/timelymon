#!/bin/bash
readonly RATES=(1000 10000 100000 1000000)
readonly WORKERS=(1 2 4 8 16)
readonly POLICY='true'
readonly INPUT_DATA_FILE='one_hour'
readonly DIR=$(dirname "$(readlink -n "$0")")

readonly DATA_DIR='../data/'

function status() {
    for run in {1..6}
    do
        tput cuu1 tput el
    done
    completed='>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>>'
    incomplete='                                   '
    let progress=$(bc <<< "($5*35)/$6")
    let togo=$(bc <<< "35-$progress")
    let percent_done=$(bc <<< "($progress*100/35)")
    echo -ne "Running:\
              \n\t- Query:   $1      \
              \n\t- Workers: $2      \
              \n\t- Rate:    $3 e/s  \
              \n\t- Input:   $4      \
              \n[${completed:0:$progress}${incomplete:0:$togo}] $percent_done%\n"
}

function eexit() {
    >&2 echo "\n$@\n"
    exit 1
}

function run() {
    local policy="$1"
    local workers="$2"
    local input_data_file="$3"
    local rate="$4"
    local verbose="$5"
    local output="$DIR/output"
    cd "$DIR"
    local date=`date '+%Y_%m_%d_%H_%M_%S'`
    local command="RUSTFLAGS=-Awarnings cargo run --bin verify -- '$policy'
    $DATA_DIR$input_data_file $workers $rate
    > $output/${input_data_file}_${rate}r_${workers}w_$policy_$date"
    if [ "$verbose" = true ] ; then
        eval ${command}
    else
            eval $command 2> /dev/null
    fi
}

function main() {
    local rates=("${RATES[@]}")
    local workers=("${WORKERS[@]}")
    local input_data_file="$INPUT_DATA_FILE"
    local policy="$POLICY"
    local verbose=false
 
    while getopts "p:w:r:f:v" opt; do
	case "$opt" in
	    r) rates=($OPTARG) ;;
	    w) workers=($OPTARG) ;;
	    f) input_data_file=$OPTARG ;;
	    p) policy=$OPTARG ;;
        v) verbose=true ;;
	    \?) >&2 echo "Invalid option: -$OPTARG"; exit 1;;
	esac
    done

    local i=0
    echo -e "\n\n\n\n\n\n"
    let max=$(bc <<< "${#rates[@]}*${#workers[@]}")
    for r in "${rates[@]}"; do
   	    for w in "${workers[@]}"; do
   	    	run "$policy" $w "$input_data_file" $r $verbose
            
            let i+=1
            
            status $policy $w $r $input_data_file $i $max
   	    done
    done
}

main "$@"

