#!/bin/bash
readonly RATE=1000
readonly WORKERS=1
readonly POLICY='true'
readonly INPUT_DATA_FILE='one_hour'
readonly DIR=$(cd $(dirname "$0"); pwd)

readonly DATA_DIR='../data/'
readonly OUTPUT_FILE="$DIR/output/default_${POLICY}_${RATE}_${WORKERS}_${INPUT_DATA_FILE}.out"
readonly LOG_FILE="$DIR/logs/${POLICY}_${RATE}_${WORKERS}_${INPUT_DATA_FILE}.log.out"

function status() {
    status="Running:\
              \n\t- Query:   $1      \
              \n\t- Workers: $2      \
              \n\t- Rate:    $3 e/s  \
              \n\t- Input:   $4      \
	      \n"
    echo -ne $status
}

function run() {
    local policy="${1}"
    local workers="$2"
    local input_data_file="$3"
    local rate="$4"
    local verbose="$5"
    local output="$6"
    cd "$DIR"
    local command="RUSTFLAGS=-Awarnings cargo run --release --features='simplify_formulas, optimise_evaluation' --bin verify -- \"${policy}\"
    '$DATA_DIR$input_data_file' $workers $rate $output"
    echo $command
    echo "===================================================" >> $LOG_FILE
    echo -ne $status >> $LOG_FILE
    if [ "$verbose" = true ] ; then
	eval ${command}
    else
        eval $command 1>/dev/null
    fi
}

function main() {
    local rate=$RATE
    local workers=$WORKERS
    local input_data_file="$INPUT_DATA_FILE"
    local policy="$POLICY"
    local verbose=false
    local output="$OUTPUT"
    local name=""
 
    while getopts "p:w:r:f:o:n:v" opt; do
	case "$opt" in
	    r) rate=$OPTARG ;;
	    w) workers=$OPTARG ;;
	    Benchmark_10K) input_data_file=$OPTARG ;;
	    p) policy=${OPTARG} ;;
            v) verbose=true ;;
	    o) output=${OPTARG} ;;
	    n) name=${OPTARG} ;;
	    \?) >&2 echo "Invalid option: -$OPTARG"; exit 1;;
	esac
    done

    if [ $name -eq "" ]
    then
	    name=${policy}
    fi

    status "${name}" $workers $rate "$input_data_file"
    run "${policy}" $workers "$input_data_file" $rate $verbose ${output}
}

main "$@"

