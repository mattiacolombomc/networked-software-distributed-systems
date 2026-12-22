/* EXERCISE 6 (slides MPI_03_collective)
   Write a program that filters large arrays of numbers:
     - Process P0 broadcasts a number N
     - Each process creates a random array of numbers
     - Each process filters the input list by retaining only numbers that are multiples of N
     - Process P0 receives the results from all other processes, stores them in an array, and prints them */
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <mpi.h>

// Creates an array of random numbers.
int* create_random_array(int num_elements, int max_value)
{
    int* arr = (int*)malloc(sizeof(int) * num_elements);
    for (int i = 0; i < num_elements; i++)
    {
        arr[i] = (rand() % max_value);
    }
    return arr;
}

// Process 0 selects a number num.
// All other processes have an array that they filter to only keep the elements
// that are multiples of num.
// Process 0 collects the filtered arrays and print them.
int main(int argc, char** argv)
{
    // Maximum value for each element in the arrays
    const int max_val = 100;
    // Number of elements for each processor
    int num_elements_per_proc = 50;
    // Number to filter by
    int num_to_filter_by = 2;
    if (argc > 1)
    {
        num_elements_per_proc = atoi(argv[1]);
    }

    // Init random number generator
    srand(time(NULL));

    MPI_Init(NULL, NULL);

    int my_rank, world_size;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    // Process 0 selects the num
    int num;
    if (my_rank == 0)
    {
        num = num_to_filter_by;
    }

    //Send the number to everyone
    MPI_Bcast(&num, 1, MPI_INT, 0, MPI_COMM_WORLD);

    // NOTE: from here the code is split in two blocks: what a worker does and what P0 does.
    if (my_rank != 0)
    {
        /************************************************/
        /******************** WORKER ********************/
        /************************************************/
        /* NOTE: a variable declared inside { } exists only until the closing }. */

        //Each worker creates a random array of numbers
        int* arr = create_random_array(num_elements_per_proc, max_val);
        int* filtered_arr = (int*)malloc(sizeof(int) * num_elements_per_proc);

        //Keep only the multiples of num, one next to the other at the start of filtered_arr
        int k = 0;
        for (int i = 0; i < num_elements_per_proc; i++)
        {
            if (arr[i] % num == 0)
            {
                filtered_arr[k] = arr[i];
                k++;
            }
        }

        //Each MPI process has his 'k': the worker sends k numbers, P0 will read how many from the status
        MPI_Send(filtered_arr, k, MPI_INT, 0, 0, MPI_COMM_WORLD);

        /* NOTE: every malloc has its free. arr was allocated inside create_random_array.
           After MPI_Send returns the data has been handed over, so the buffers can be freed. */
        free(arr);
        free(filtered_arr);
    }
    else
    {
        /************************************************/
        /******************** P0 ********************/
        /************************************************/
        int* recv_buffer = (int*)malloc(sizeof(int) * num_elements_per_proc);
        int* all_filtered_numbers = (int*)malloc(sizeof(int) * num_elements_per_proc * world_size);
        int first_free = 0;

        // Process 0 receives the filtered arrays from all other processes
        for (int i = 1; i < world_size; i++)
        {
            MPI_Status status;
            MPI_Recv(recv_buffer, num_elements_per_proc, MPI_INT, i, 0, MPI_COMM_WORLD, &status);

            int count;
            MPI_Get_count(&status, MPI_INT, &count);

            for (int j = 0; j < count; j++)
            {
                //all received numbers are already filtered, just copy them
                all_filtered_numbers[first_free] = recv_buffer[j];
                first_free++;
            }
        }

        //Print the complete array
        printf("Complete filtered array:\n");
        for (int i = 0; i < first_free; i++)
        {
            printf("%d ", all_filtered_numbers[i]);
        }
        printf("\n");

        /* NOTE: P0 frees only what P0 has allocated. */
        free(recv_buffer);
        free(all_filtered_numbers);
    }

    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
}
