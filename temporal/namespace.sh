#!/bin/sh
# Creates the default namespace once the server answers.
set -eu
for _ in $(seq 60); do
  temporal operator namespace describe -n default > /dev/null 2>&1 && exit 0
  temporal operator namespace create -n default > /dev/null 2>&1 || sleep 2
done
echo "the default namespace could not be created" >&2
exit 1
