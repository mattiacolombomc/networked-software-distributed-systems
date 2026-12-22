#include <stdio.h>
#include <stdlib.h>
#include <mpi.h>

/*
 * Group number: XX
 *
 * Group members
 *  - Student 1
 *  - Student 2
 *  - Student 3
 */

const int N = 256;

// Allocates and initializes matrix
int* generate_matrix()
{
    int* A = (int*)malloc(N * N * sizeof(int));
    for (int i = 0; i < N * N; i++)
    {
        A[i] = rand() % 100;
    }
    return A;
}

// Returns the value at the given row and column
int val(int* A, int r, int c)
{
    return A[r * N + c];
}

int main(int argc, char** argv)
{
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (N % size != 0)
    {
        if (rank == 0) printf("N must be a multiple of the number of processes.\n");
        MPI_Finalize();
        return 0;
    }

    // Process 0 allocates and initializes the entire matrix A (use generate_matrix)
    int* matrix = NULL;
    /*
     * Each process gets N/size rows, plus 2 extra rows that are always allocated:
     * the one before is filled only if I have a neighbor above (rank > 0),
     * the one after only if I have a neighbor below (rank < size - 1).
     * The address of the row in position k of my buffer is myMatrix + k * N:
     *   position 0            row of the neighbor above
     *   positions 1 .. N/size my rows (written by the Scatter)
     *   position N/size + 1   row of the neighbor below
     */
    int* myMatrix = (int*)malloc((N * (N / size) + 2 * N) * sizeof(int));

    // Names for the four addresses of my buffer used in the calls below
    int* rowAbove = myMatrix; // Position 0: last row of the process above me
    int* myFirstRow = myMatrix + N; // Position 1
    int* myLastRow = myMatrix + N * (N / size); // Position N/size
    int* rowBelow = myMatrix + N * (N / size + 1); // Position N/size + 1: first row of the process below me

    // One counter for each of my rows, all starting from 0
    int* localMinimaCounter = (int*)calloc(N / size, sizeof(int));
    int* globalMinimaCounter = NULL; // Only process 0 will allocate it, to collect the results from all processes

    if (rank == 0)
    {
        matrix = generate_matrix();
        globalMinimaCounter = (int*)malloc(N * sizeof(int)); // One counter for each row of the whole matrix
    }

    /*
     * NOTE: The counts are in ELEMENTS, not in rows: each process gets N/size rows
     * and a row has N elements, so N * (N/size) ints each.
     * The receive buffer is myFirstRow: my rows start from position 1.
     */
    MPI_Scatter(matrix, N * (N / size), MPI_INT, myFirstRow, N * (N / size), MPI_INT, 0, MPI_COMM_WORLD);

    // Detect the local minima in parallel

    /*
     * To check if a candidate is a local minimum we need its neighbors:
     * the ones of my first and of my last row are in another process, so we have to receive them.
     *
     * NOTE: if I have a neighbor above me in the matrix, I send him my first row (position 1)
     * and I receive its last row, saving it at the start of my buffer (position 0).
     */
    if (rank > 0)
    {
        /*********** NOTE: AVOID DEADLOCKS USING SENDRECV() ***********/
        MPI_Sendrecv(myFirstRow, N, MPI_INT, rank - 1, 0,
                     rowAbove, N, MPI_INT, rank - 1, 0,
                     MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    }

    /*
     * NOTE: if I have a neighbor under me in the matrix, I send him my last row (position N/size),
     * that he'll save at the start of his buffer, and I receive its first row,
     * saving it in the last row of my buffer (position N/size + 1).
     */
    if (rank < size - 1)
    {
        /*********** NOTE: AVOID DEADLOCKS USING SENDRECV() ***********/
        MPI_Sendrecv(myLastRow, N, MPI_INT, rank + 1, 0,
                     rowBelow, N, MPI_INT, rank + 1, 0,
                     MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    }

    /*
     * Check all my rows: they are in positions 1 .. N/size of my buffer
     * (position 0 and position N/size + 1 are the rows of my neighbors).
     * The first and the last column are skipped by the limits of j.
     */
    for (int i = 1; i <= N / size; i++)
    {
        // First row of the whole matrix: it is the first row of process 0
        if (rank == 0 && i == 1) continue;
        // Last row of the whole matrix: it is the last row of the last process
        if (rank == size - 1 && i == N / size) continue;

        for (int j = 1; j < N - 1; j++)
        {
            int candidate = val(myMatrix, i, j);
            if (candidate < val(myMatrix, i - 1, j) && candidate < val(myMatrix, i + 1, j) && candidate <
                val(myMatrix, i, j - 1) && candidate < val(myMatrix, i, j + 1))
            {
                localMinimaCounter[i - 1]++; // Counters start from 0, my rows from 1
            }
        }
    }
    // Process 0 collects and prints the number of local minima in each row, in order
    // Format of each line: printf("Row: %d, local minima: %d\n", row, count);
    MPI_Gather(localMinimaCounter, N / size, MPI_INT, globalMinimaCounter, N / size, MPI_INT, 0, MPI_COMM_WORLD);
    if (rank == 0)
    {
        for (int i = 0; i < N; i++)
        {
            printf("Row: %d, local minima: %d\n", i, globalMinimaCounter[i]);
        }
    }

    // Free memory
    free(matrix);
    free(myMatrix);
    free(localMinimaCounter);
    free(globalMinimaCounter);

    MPI_Finalize();
    return 0;
}
