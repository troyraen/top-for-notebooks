usage(){
    cat <<'EOF'
Usage: bash monitor-top.sh [-r RUN_ID] [-s N] [-u | -g PATTERN] [-t TAG] [-f FILE] [-h]

Save `top` output every N seconds until you press Ctrl-C.
While it runs, press Enter to save output now, or type a string and press Enter to tag the next output with it.

Options:
  -r RUN_ID   Write to $TOPLOGS_DIR/RUN_ID/ (TOPLOGS_DIR defaults to this repo's toplogs/ folder).
              Without -r, write to the current directory.
  -s N        Save output at least every N seconds (default 5).
  -u          Only processes owned by $USER. Can't be used with -g.
  -g PATTERN  Only processes whose `ps -ef` line matches PATTERN (e.g., python). Can't be used with -u.
  -t TAG      Tag the first output with TAG.
  -f FILE     Log file name (default <hostname>.top.log).
  -h          Show this help.

Example: bash monitor-top.sh -r my-notebook/first-try -u -s 2
EOF
}

fout="$(hostname).top.log"
sleepn=5
timetag=""
while getopts f:g:r:s:t:uh flag; do
    case $flag in
        f) fout=$OPTARG;;
        g) grep_pattern=$OPTARG;;
        r) runid=$OPTARG;;
        s) sleepn=$OPTARG;;
        t) timetag=$OPTARG;;
        u) user_only=true;;
        h) usage; exit 0;;
        ?) usage >&2; exit 1;;
    esac
done

# Check args. -u and -p are mutually exclusive.
if [ "$user_only" == true ] && [ $grep_pattern ]; then
    echo "Error: 'g' and 'u' flags are mutually exclusive."
    exit 1
fi

_grep_pids_echo_flags(){
    pid_flags=()
    if [ "$grep_pattern" ]; then
        pids=($(ps -ef | grep ${grep_pattern} | awk '{print $2}'))
        for pid in ${pids[@]}; do pid_flags+=("-p${pid}"); done
        # MACOS
        # pids=($(ps -ef | grep ${grep_pattern} | awk '{print $3}'))
        # pid_flags=() && for pid in ${pids[@]}; do pid_flags+=("-pid ${pid}"); done
        # top ${pid_flags[@]} -o PID
    fi
    echo ${pid_flags[@]}
}

run(){
    # if runid not empty, create the directory and use it
    if [ -n "$runid" ]; then
        _toplogs=${TOPLOGS_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/toplogs}
        if [ ! -d "${_toplogs}" ]; then
            echo "Error: TOPLOGS_DIR does not exist: ${_toplogs}"
            exit 1
        fi
        _dir=${_toplogs}/${runid}
        mkdir -p ${_dir}
        _fout=${_dir}/${fout}
    else
        _fout=$fout
    fi

    while [ true ]; do
        pid_flags=("-b -n1 -Eg -eg -o-PID")
        pid_flags+=($(_grep_pids_echo_flags))
        if [ "$user_only" == true ]; then
            pid_flags+=("-u$USER")
        fi

        {
            echo ----${timetag}
            date -u '+%Y/%m/%d %H:%M:%S %Z'
            top ${pid_flags[@]}
        } | tee -a $_fout

        echo ----${timetag}
        timetag=""
        echo Saving top output every $sleepn seconds.
        echo Press Enter to save output now.
        echo Enter a string to apply it as a time_tag:
        read -t $sleepn timetag

    done
}

run
