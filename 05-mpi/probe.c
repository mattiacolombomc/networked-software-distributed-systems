 /* EXERCISE 4 (slides MPI_02_point_to_point)
   Complete the probe.c example. Write the code of the receiver:
     - Query the availability of a message and get its characteristics
     - Receive the message and print it */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

// The receiver does not know in advance the number of messages it will receive (and the source sending them).
// It dynamically gets the number of messages using a probe.
int main(int argc, char** argv) {
  MPI_Init(NULL, NULL);

  int my_rank;
  MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
  int other_rank = 1 - my_rank;

  // Sender
  if (my_rank == 0) {
    int num_msgs = 10;
    int *msgs = (int *) malloc(sizeof(int) * num_msgs);
    for (int i=0; i<num_msgs; i++) {
      msgs[i] = i;
    }
    MPI_Send(msgs, num_msgs, MPI_INT, other_rank, 0, MPI_COMM_WORLD);
    free(msgs);
  }
  // Receiver
  // Assume we don't know message size and recipient
  else {
    /* 1. the card that MPI fills with the info about the incoming message */
    MPI_Status status;

    /* 2. wait for a message from anybody, with any tag, WITHOUT receiving it */
    // NOTE: MPI_Probe doesn't RECEIVE the message!
    // NOTE: Msg type should be agreed between sender and client; if different types of messages, we use tags
    MPI_Probe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);

    /* 3. how many ints are in that message? */
    int num_msgs;
    MPI_Get_count(&status, MPI_INT, &num_msgs);

    /* 4. now I know the size: I create the array and I receive, from that sender and with that tag */
    int *msgs = (int *) malloc(sizeof(int) * num_msgs);
    MPI_Recv(msgs, num_msgs, MPI_INT, status.MPI_SOURCE, status.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    /* 5. print and free */
    for (int i = 0; i < num_msgs; i++) {
      printf("%d\t", msgs[i]);
    }
    printf("\n");
    free(msgs);
  }
  
  MPI_Finalize();
}
