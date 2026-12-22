#!/bin/zsh
# Compile and run one MPI program of this folder from the terminal.
#   ./mpi-run.sh ring          ring.c on 4 processes (default)
#   ./mpi-run.sh ring 8        ring.c on 8 processes
# The executable goes in build/ (ignored by git).
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
ARG="${1:?usage: mpi-run.sh <program> [processes]}"
NP="${2:-4}"
ARG="${ARG%.c}"
mkdir -p "$DIR/build"
mpicc -Wall "$DIR/$ARG.c" -o "$DIR/build/$ARG" -lm
cd "$DIR"
exec mpirun -np "$NP" "$DIR/build/$ARG"
