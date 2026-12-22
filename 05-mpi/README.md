# MPI: message passing programs in C

MPI (Message Passing Interface) is a standard API for parallel programs made of separate processes that share no memory and cooperate by exchanging messages. This folder holds the C programs written for the MPI part of a university course on distributed systems: three tutorial exercises, three practice solutions of past evaluation labs, and the solution delivered at the graded evaluation lab.

Every program generates its own data in the code (random values or a fixed initial condition). None of them reads an input file.

## Concepts covered

- Blocking point-to-point messages (`MPI_Send`, `MPI_Recv`): `ring.c`, `probe.c`, `filter.c`.
- Receiving a message whose size and sender are unknown (`MPI_Probe` with `MPI_ANY_SOURCE` and `MPI_ANY_TAG`, then `MPI_Get_count`): `probe.c`. `filter.c` calls `MPI_Get_count` on the status of a completed receive to learn how many values each worker sent.
- Scatter and gather (`MPI_Scatter`, `MPI_Gather`): `local_minima.c` uses both. The three simulations (`ants_simulation.c`, `temp_simulation.c`, `heat_diffusion_28.c`) use `MPI_Scatter` to distribute the initial data.
- Broadcast (`MPI_Bcast`): `filter.c`, `ants_simulation.c`.
- Domain decomposition with ghost cells exchanged through `MPI_Sendrecv`: `local_minima.c` (border rows, exchanged once), `temp_simulation.c` (one value per side at every iteration), `heat_diffusion_28.c` (one row per side at every iteration).
- Collective reductions for global statistics: `MPI_Allreduce` with `MPI_SUM` in `ants_simulation.c`, with `MPI_MIN` and `MPI_MAX` in `temp_simulation.c`, with `MPI_MAX` in `heat_diffusion_28.c`; `MPI_Reduce` with `MPI_MIN` in `heat_diffusion_28.c`.
- Stopping condition shared by all processes: in `temp_simulation.c` every process receives the same global minimum and maximum, so they all leave the loop in the same round.
- Two buffers swapped by pointer, so that each step reads only values of the previous step: `temp_simulation.c`, `heat_diffusion_28.c`.

## Programs

Tutorial exercises:

| File | What it computes | How the work is split | Key MPI calls |
| --- | --- | --- | --- |
| `ring.c` | A token goes once around a ring of processes and is incremented at each hop. Process 0 prints the number of hops. | Process `i` sends to process `(i + 1) % size`. | `MPI_Send`, `MPI_Recv` |
| `probe.c` | Process 0 sends 10 integers. Process 1 receives them without knowing the size or the sender in advance. | The receiver probes, reads the count, allocates the buffer, then receives. | `MPI_Probe`, `MPI_Get_count`, `MPI_Recv` |
| `filter.c` | Keeps only the multiples of a number chosen by process 0 (the number is 2). | Process 0 broadcasts the number. Each other process creates a random array, filters it and sends the result. Process 0 joins the results and prints them. | `MPI_Bcast`, `MPI_Send`, `MPI_Recv`, `MPI_Get_count` |

Practice solutions of past evaluation labs:

| File | What it computes | How the work is split | Key MPI calls |
| --- | --- | --- | --- |
| `ants_simulation.c` | 8 million ants on a line. For 500 iterations each ant moves toward its nearest food source and toward the center of the colony. The center is printed at every iteration. | Process 0 creates the ants and 10 food sources, broadcasts the food and scatters equal blocks of ants. Each process updates its own ants. The center is the sum of the local averages divided by the number of processes. | `MPI_Bcast`, `MPI_Scatter`, `MPI_Allreduce` |
| `local_minima.c` | For each row of a 256 x 256 random matrix, the number of cells smaller than their four neighbors (cells on the matrix border are skipped). | Process 0 scatters blocks of rows. Neighboring processes exchange their border rows once. The per-row counters are gathered by process 0 in row order. | `MPI_Scatter`, `MPI_Sendrecv`, `MPI_Gather` |
| `temp_simulation.c` | Temperature diffusion on 1000 points of a line. Each point becomes the average of itself and its neighbors. Rounds of 1000 iterations repeat until maximum minus minimum is below 0.001. | Process 0 scatters equal chunks. Each process keeps one ghost cell per side and refreshes it at every iteration. Global minimum and maximum are computed after each round. | `MPI_Scatter`, `MPI_Sendrecv`, `MPI_Allreduce` |

Evaluation lab: `heat_diffusion_28.c`, described in the next section.

## Evaluation lab

`heat_diffusion_28.c` was written by a group of three students during a timed lab session. The skeleton provided the constants, the matrix generator and the print function.

The problem: a 256 x 256 matrix of doubles holds the temperature of a plate. The cells on the border of the matrix keep their initial value. At every iteration each interior cell takes the average of its four neighbors (up, down, left, right), computed on the values of the previous iteration. The simulation runs for 1000 iterations. Every 10 iterations the program prints the maximum value in the matrix and the row and column where it is.

How the solution works:

- **Domain split.** Process 0 builds the matrix and `MPI_Scatter` gives every process a block of `N / size` consecutive rows. If 256 is not a multiple of the number of processes the program prints an error and calls `MPI_Abort`. Each process allocates two buffers (old and new values) with one extra row for each neighbor it has: one for the first and the last process, two for the others.
- **Border exchange.** At the start of every iteration a process calls `MPI_Sendrecv` with the process above (it sends its first row and receives that process's last row) and with the process below (it sends its last row and receives that process's first row). Only the `N - 2` interior columns are sent, because the update never reads the first or last column of a neighbor's row.
- **Update.** Each process writes the new values of its rows into the second buffer. Cells on the border of the whole matrix are copied unchanged. Then the two buffer pointers are swapped.
- **Aggregation.** Every 10 iterations each process finds its local maximum and the position of that cell in the whole matrix (as `row * N + column`). `MPI_Allreduce` with `MPI_MAX` gives the global maximum to every process. A process whose local maximum equals the global one proposes its index, the others propose `N * N`, which is out of range. `MPI_Reduce` with `MPI_MIN` delivers the smallest proposed index to process 0, so if the maximum appears in more than one cell the first one in row order is reported. Process 0 prints the result.

Setting `DEBUG` to 1 at the top of the file replaces the random matrix with zeros and a single cell at 1000 in the middle, which makes the output deterministic.

## How to run

Requirements: an MPI implementation that provides `mpicc` and `mpirun` (the files compile with Open MPI 5.0.11), `zsh` for the script, and CMake 3.20 or later for the CMake alternative.

`mpi-run.sh <program> [processes]` compiles one file with `mpicc -Wall` into `build/` and starts it with `mpirun -np`. The default is 4 processes.

```sh
cd 05-mpi
./mpi-run.sh ring                  # ring.c on 4 processes
./mpi-run.sh ring 8                # ring.c on 8 processes
./mpi-run.sh probe 2               # written for exactly 2 processes
./mpi-run.sh filter
./mpi-run.sh ants_simulation
./mpi-run.sh local_minima
./mpi-run.sh temp_simulation
./mpi-run.sh heat_diffusion_28 4
```

Number of processes:

- `probe` must run with 2 processes. With the default of 4 it prints the message and then does not terminate.
- `local_minima` and `heat_diffusion_28` need a number of processes that divides 256.
- `ants_simulation` needs a number that divides 8,000,000. It is the slowest program of the folder.
- `temp_simulation` does not check the number of processes. Use one that divides 1000.
- `filter` needs at least 2 processes, because process 0 only collects the results.

Arguments: `filter` accepts the number of elements per process as an optional argument (default 50). The other programs take no arguments. The script does not forward arguments, so call `mpirun` on the executable it built:

```sh
./mpi-run.sh filter                # builds build/filter
mpirun -np 4 build/filter 10
```

CMake alternative: `CMakeLists.txt` builds one executable per C file and adds a `run_<name>` target that starts it with `mpirun`.

```sh
cmake -S . -B cmake-build-debug                      # add -DNP=8 to change the number of processes (default 4)
cmake --build cmake-build-debug                      # builds all the programs
cmake --build cmake-build-debug --target run_ring    # builds and runs ring
```

## Origin of the files

The tutorial and evaluation files started from skeletons of the course material, which provide the constants, the data generators and the output format.
