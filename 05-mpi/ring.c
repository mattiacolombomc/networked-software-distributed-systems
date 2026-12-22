/* EXERCISE 3 (slides MPI_02_point_to_point)
   Write a ring communication program. A set of processes exchange a token:
     - Process P0 sends the token to P1
     - Process P1 sends the token to P2
     - ...
     - The program terminates after a given number of iterations over the ring */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

// Send a message in a ring starting from process 0 and increment by one at each hop.
// When the message gets back to process 0, print the number of hops.
int main(int argc, char** argv) {
  MPI_Init(NULL, NULL);

  int my_rank, world_size;
  MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
  MPI_Comm_size(MPI_COMM_WORLD, &world_size);

  int num_hops = 0; //AKA token

  //at each cycle iteration i, rank = i is the sender, rank = (i+1) % world_size is the receiver
  //before sending if (i+1) % world_size = 0 it means that we should send back to rank 0 so the process is over, otherwise we go on
  //ex. 4 senders
  // 0+1 % 4 = 1
  // ↑         ↑
  // sender (i)   recipient aka (i+1) % world_size
  // 1+1 % 4 = 2
  // 2+1 % 4 = 3
  // 3+1 % 4 = 0

  for (int i = 0 ; i < world_size ; i++)
  {

    if (my_rank == i)
    {
      //increment the token
      num_hops++;
      //send to next recipient; 0 as tag is fine because only one type of message is sent
      MPI_Send(&num_hops, 1, MPI_INT, (i+1) % world_size, 0, MPI_COMM_WORLD);
    }
    
    // (i+1) % world_size is the recipient for iteration i
    else if (my_rank == (i+1) % world_size) {
      MPI_Recv(&num_hops, 1, MPI_INT, i, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    }

  }
  if (my_rank == 0) {
    printf("Final number of hops in process %d = %d\n", my_rank, num_hops);
  }
  
  MPI_Finalize();
}
