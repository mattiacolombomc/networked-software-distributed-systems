#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <math.h>

/*
 * Group number: XX
 *
 * Group members
 *  - Student 1
 *  - Student 2
 *  - Student 3
 */

const double L = 100.0;                 // Length of the 1d domain
const int n = 1000;                     // Total number of points
const int iterations_per_round = 1000;  // Number of iterations for each round of simulation
const double allowed_diff = 0.001;      // Stopping condition: maximum allowed difference between values

double initial_condition(double x, double L) {
    return fabs(x - L / 2);
}

int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    // Allocation and initialization of the temperature values (use initial_condition)

    /*
     * Process 0 initializes all the points.
     * Point i is at position x = i * L / (n - 1): t[0] is at x = 0 and t[n-1] is at x = L.
     */
    double* allTemperatures = NULL; // Exists in every process, allocated only in process 0
    if (rank == 0) {
        allTemperatures = (double*)malloc(n * sizeof(double));
        for (int i = 0; i < n; i++) {
            allTemperatures[i] = initial_condition(i * L / (n - 1), L);
        }
    }

    /*
     * Each process gets n/size points, plus 2 extra cells for the points of its neighbors:
     *   position 0             last point of the process before me
     *   positions 1 .. n/size  my points (written by the Scatter)
     *   position n/size + 1    first point of the process after me
     * Process 0 never fills position 0 and the last process never fills the last position:
     * they are never read.
     *
     * NOTE: two buffers, because the new value of a point is computed
     * from the OLD values of its neighbors: we cannot update in place.
     */
    double* myOldBuffer = (double*)malloc((n / size + 2) * sizeof(double));
    double* myNewBuffer = (double*)malloc((n / size + 2) * sizeof(double));

    // Labels for the positions in my buffers
    int first = 1;                 // Position of my first point
    int last = n / size;           // Position of my last point
    int leftNeighborValuePosition = 0;          // Where I store the value before my first point: it comes from process rank - 1
    int rightNeighborValuePosition = last + 1;  // Where I store the value after my last point: it comes from process rank + 1

    // NOTE: the counts are in elements, and my points start from position first, not from position 0
    MPI_Scatter(allTemperatures, n / size, MPI_DOUBLE, &myOldBuffer[first], n / size, MPI_DOUBLE, 0, MPI_COMM_WORLD);

    int round = 0;
    while (1) {
        // Perform one round of iterations
        round++;
        for (int t = 0; t < iterations_per_round; t++) {
            /*
             * 1. Exchange with the neighbors, once per iteration (the values change at every iteration).
             * If I have a process before me, I send him my first point and I receive his last one.
             * Process 0 has no process before him: the condition is false and he skips this exchange.
             */
            if (rank > 0) {
                /*********** NOTE: AVOID DEADLOCKS USING SENDRECV() ***********/
                /*
                 * How to read MPI_Sendrecv: the first line is the SEND, the second line is the RECEIVE.
                 *   MPI_Sendrecv(what I send, how many, type, to which process, tag,
                 *                where I store what I receive, how many, type, from which process, tag,
                 *                communicator, status);
                 *
                 * SEND:    my first point, myOldBuffer[first] (1 double), to process rank - 1
                 * RECEIVE: 1 double from process rank - 1 (it is his last point),
                 *          stored in myOldBuffer[leftNeighborValuePosition]
                 */
                MPI_Sendrecv(&myOldBuffer[first], 1, MPI_DOUBLE, rank - 1, 0,
                             &myOldBuffer[leftNeighborValuePosition], 1, MPI_DOUBLE, rank - 1, 0,
                             MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            }

            /*
             * If I have a process after me, I send him my last point and I receive his first one.
             * The last process has no process after him: he skips this exchange.
             */
            if (rank < size - 1) {
                /*
                 * SEND:    my last point, myOldBuffer[last] (1 double), to process rank + 1
                 * RECEIVE: 1 double from process rank + 1 (it is his first point),
                 *          stored in myOldBuffer[rightNeighborValuePosition]
                 */
                MPI_Sendrecv(&myOldBuffer[last], 1, MPI_DOUBLE, rank + 1, 0,
                             &myOldBuffer[rightNeighborValuePosition], 1, MPI_DOUBLE, rank + 1, 0,
                             MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            }

            // 2. Update of my points: the same loop for every process
            for (int i = first; i <= last; i++) {
                if (rank == 0 && i == first) {
                    // First point of the whole domain: it has only the neighbor after it
                    myNewBuffer[i] = (myOldBuffer[i] + myOldBuffer[i + 1]) / 2.0;
                } else if (rank == size - 1 && i == last) {
                    // Last point of the whole domain: it has only the neighbor before it
                    myNewBuffer[i] = (myOldBuffer[i - 1] + myOldBuffer[i]) / 2.0;
                } else {
                    myNewBuffer[i] = (myOldBuffer[i - 1] + myOldBuffer[i] + myOldBuffer[i + 1]) / 3.0;
                }
            }

            // 3. The new values become the old ones for the next iteration (no copy: we swap the two pointers)
            double* swap = myOldBuffer;
            myOldBuffer = myNewBuffer;
            myNewBuffer = swap;
        }

        // Compute global minimum and maximum

        // Each process finds the minimum and the maximum among its points (after the swap they are in myOldBuffer)
        double local_min = myOldBuffer[first];
        double local_max = myOldBuffer[first];
        for (int i = first; i <= last; i++) {
            if (myOldBuffer[i] < local_min) local_min = myOldBuffer[i];
            if (myOldBuffer[i] > local_max) local_max = myOldBuffer[i];
        }

        /*
         * NOTE: Allreduce and not Reduce, because the result is needed by EVERY process:
         * all of them have to decide whether to stop.
         */
        double global_min, global_max;
        MPI_Allreduce(&local_min, &global_min, 1, MPI_DOUBLE, MPI_MIN, MPI_COMM_WORLD);
        MPI_Allreduce(&local_max, &global_max, 1, MPI_DOUBLE, MPI_MAX, MPI_COMM_WORLD);
        double max_diff = global_max - global_min;

        if (rank == 0) {
            printf("Round: %d\tMin: %f\tMax: %f\tDiff: %f\n", round, global_min, global_max, max_diff);
        }

        // Implement stopping conditions (break)
        // Every process has the same max_diff, so they all leave the loop in the same round
        if (max_diff < allowed_diff) {
            break;
        }
    }

    // Deallocation
    free(allTemperatures);
    free(myOldBuffer);
    free(myNewBuffer);

    MPI_Finalize();
    return 0;
}
