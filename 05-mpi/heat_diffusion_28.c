/*
 * Group number: 28
 */

#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <float.h>

// Set DEBUG to 1 to obtain a deterministic matrix and check the correctness of your code
#define DEBUG 0

// Size of the matrix (N x N). It must be a multiple of the number of processes
const int N = 256;

// Number of iterations of the simulation
const int num_iterations = 1000;

// The maximum value is reported every report_every iterations
const int report_every = 10;

// Access the value of matrix A (stored in a linear array, row-major format) in row r and column c.
// It works on any array with rows of N elements (also on a portion of the matrix)
#define val(A, r, c) ((A)[(r) * N + (c)])

// ---------------------------------------------------------------------------------------------
// PROVIDED: do not modify
// ---------------------------------------------------------------------------------------------

// Initializes the N x N matrix A: global borders are 0, other values are pseudo-random in [0, 100)
// With DEBUG = 1 all values are 0, except for a single point in the middle of the matrix (1000)
static void generate_matrix(double *A)
{
    for (int r = 0; r < N; r++)
    {
        for (int c = 0; c < N; c++)
        {
            if (DEBUG)
            {
                val(A, r, c) = (r == N / 2 && c == N / 2) ? 1000.0 : 0.0;
            }
            else if (r == 0 || r == N - 1 || c == 0 || c == N - 1)
            {
                val(A, r, c) = 0.0;
            }
            else
            {
                val(A, r, c) = (double)(rand() % 100);
            }
        }
    }
}

// prints the maximum value of the matrix at a given iteration and its position
// (index is the position in the linear array: row * N + column)
static void print_max(int iteration, double max, int index)
{
    printf("Iteration: %d, max: %.6f, position: (%d, %d)\n", iteration, max, index / N, index % N);
}

// ---------------------------------------------------------------------------------------------

int main(int argc, char **argv)
{
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (N % size != 0)
    {
        if (rank == 0)
        {
            // As discussed in class, we verify that N should be a multiple of the processes used
            fprintf(stderr, "N (%d) must be a multiple of the number of processes (%d)\n", N, size);
        }
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    double *matrix = NULL;
    double *new_buf = NULL;
    double *old_buf = NULL;
    int rowsPerProc = N / size;
    int numElementsPerProc = rowsPerProc * N;

    if (rank == 0)
    {
        matrix = (double *)malloc(sizeof(double) * N * N);
        generate_matrix(matrix);
    }

    if (rank != 0 && rank != size - 1)
    {
        new_buf = (double *)malloc(sizeof(double) * (numElementsPerProc + 2 * N));
        old_buf = (double *)malloc(sizeof(double) * (numElementsPerProc + 2 * N));
    }
    else
    {
        new_buf = (double *)malloc(sizeof(double) * (numElementsPerProc + N));
        old_buf = (double *)malloc(sizeof(double) * (numElementsPerProc + N));
    }

    // position of my first element in my buffers: process 0 has no row before its own rows
    int offset;
    if (rank == 0)
    {
        offset = 0;
    }else
    {
        offset = N;
    }

    MPI_Scatter(matrix, numElementsPerProc, MPI_DOUBLE,
                old_buf + offset, numElementsPerProc, MPI_DOUBLE,
                0, MPI_COMM_WORLD);

    for (int it = 1; it <= num_iterations; it++)
    {

        // Processes that have a PREDECESSOR processor: I send my first row, I receive his last row
        if (rank > 0)
        {
            MPI_Sendrecv(old_buf + offset + 1, N - 2, MPI_DOUBLE, rank - 1, 0,
                         old_buf + 1, N - 2, MPI_DOUBLE, rank - 1, 0,
                         MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }

        // psrocesses that have a SUCCESSOR processor: I send my last row, I receive his first row
        if (rank < size - 1)
        {
            MPI_Sendrecv(old_buf + offset + numElementsPerProc - N + 1, N - 2, MPI_DOUBLE, rank + 1, 0,
                         old_buf + offset + numElementsPerProc + 1, N - 2, MPI_DOUBLE, rank + 1, 0,
                         MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        }
        double *my_old = old_buf + offset;
        double *my_new = new_buf + offset;

        for (int i = 0; i < rowsPerProc; i++)
        {
            for (int j = 0; j < N; j++)
            {
                if (rank == 0 && i == 0)
                {
                    // First row of the whol matrix
                    val(my_new, i, j) = val(my_old, i, j);
                }else if (rank == size - 1 && i == rowsPerProc - 1){
                    val(my_new, i, j) = val(my_old, i, j);
                }else if (j == 0 || j == N - 1){
                    // First and last column
                    val(my_new, i, j) = val(my_old, i, j);
                }else{
                    // average of top, bottom, left and right
                    val(my_new, i, j) = (val(my_old, i - 1, j) + val(my_old, i + 1, j) +
                                         val(my_old, i, j - 1) + val(my_old, i, j + 1)) /
                                        4.0;
                }
            }
        }

        double *x = old_buf;
        old_buf = new_buf;
        new_buf = x;

        if (it % report_every == 0)
        {
            double *my_values = old_buf + offset;
            double my_max = val(my_values, 0, 0);
            int my_max_index = (rank * rowsPerProc) * N;
            for (int i = 0; i < rowsPerProc; i++)
            {
                for (int j = 0; j < N; j++)
                {
                    if (val(my_values, i, j) > my_max)
                    {
                        my_max = val(my_values, i, j);
                        int global_row = rank * rowsPerProc + i;
                        my_max_index = global_row * N + j;
                    }
                }
            }

            double global_max;
            MPI_Allreduce(&my_max, &global_max, 1, MPI_DOUBLE, MPI_MAX, MPI_COMM_WORLD);

            int my_proposed_index = N * N;
            if (my_max == global_max)
            {
                my_proposed_index = my_max_index;
            }
            int global_max_index;
            MPI_Reduce(&my_proposed_index, &global_max_index, 1, MPI_INT, MPI_MIN, 0, MPI_COMM_WORLD);

            if (rank == 0)
            {
                print_max(it, global_max, global_max_index);
            }
        }
    }

    free(matrix);
    free(new_buf);
    free(old_buf);

    MPI_Finalize();
    return 0;
}
