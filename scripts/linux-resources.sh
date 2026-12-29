#!/bin/sh
set -eu

memory=$(awk '$1=="MemTotal:" {total=$2} $1=="MemAvailable:" {free=$2} END{if (total>0) print int(free*100/total); else exit 1}' /proc/meminfo)
[ "$memory" -ge 20 ] || { echo 'Linux memory headroom below 20%' >&2; exit 1; }
path=$(awk -F: '$1=="0" {print $3}' /proc/self/cgroup)
[ -n "$path" ] || { echo 'Cannot verify cgroup v2 memory headroom' >&2; exit 1; }
path=/sys/fs/cgroup${path%/}
while :; do
  if [ "$path" = /sys/fs/cgroup ] && [ ! -e "$path/memory.max" ]; then
    test -r "$path/cgroup.controllers"
    break
  fi
  [ -r "$path/memory.max" ] && [ -r "$path/memory.current" ] || {
    echo 'Cannot read cgroup memory headroom' >&2
    exit 1
  }
  limit=$(cat "$path/memory.max")
  if [ "$limit" != max ]; then
    used=$(cat "$path/memory.current")
    awk -v limit="$limit" -v used="$used" 'BEGIN{exit !(limit > 0 && used <= 0.8*limit)}' || {
      echo 'Effective cgroup memory headroom below 20%' >&2
      exit 1
    }
  fi
  [ "$path" != /sys/fs/cgroup ] || break
  path=${path%/*}
done
df -Pk . | awk 'NR==2{f=$4} END{if(f<31457280){print "Disk headroom below 30 GiB" > "/dev/stderr"; exit 1}}'
