#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <mpi.h>
#include <math.h>

/*
 * Group number: XX
 *
 * Group members
 *  - Student 1
 *  - Student 2
 *  - Student 3
 */

const float min = 0;
const float max = 1000;
const float len = max - min;
const int num_ants = 8 * 1000 * 1000;
const int num_food_sources = 10;
const int num_iterations = 500;

float random_position() {
  return min + (float) (((double) rand() / RAND_MAX) * (max - min));
}

/*
 * Process 0 invokes this function to initialize food sources.
 */
void init_food_sources(float* food_sources) {
  for (int i=0; i<num_food_sources; i++) {
    food_sources[i] = random_position();
  }
}

/*
 * Process 0 invokes this function to initialize the position of ants.
 */
void init_ants(float* ants) {
  for (int i=0; i<num_ants; i++) {
    ants[i] = random_position();
  }
}


int main() {
  MPI_Init(NULL, NULL);

  int rank;
  int num_procs;
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &num_procs);

  if (num_ants % num_procs != 0) {
    if (rank == 0) printf("The number of ants must be a multiple of the number of processes.\n");
    MPI_Finalize();
    return 0;
  }

  srand(rank);

  // Allocate space in each process for food sources and ants
  float* ants = NULL; // exists in every process, allocated only in P0
  float* food_sources = (float*) malloc(sizeof(float)*num_food_sources);
  float* myAnts = (float*) malloc(sizeof(float)*(num_ants/num_procs));
  float avg;

  // Process 0 initializes food sources and ants
  if (rank == 0) {
    ants = (float*) malloc(sizeof(float)*num_ants);
    init_ants(ants);
    init_food_sources(food_sources);
  }

  // Process 0 distributes food sources and ants
  MPI_Bcast(food_sources, num_food_sources, MPI_FLOAT, 0, MPI_COMM_WORLD);
  MPI_Scatter(ants, num_ants/num_procs, MPI_FLOAT, myAnts, num_ants/num_procs, MPI_FLOAT, 0, MPI_COMM_WORLD);

  // Iterative simulation
  double center = 0;
  for (int iter=0; iter<num_iterations; iter++) {
    // NOTE: double because a float keeps about 7 significant digits and the sum reaches 10^9
    double sum = 0;
    float myAvg = 0;
    for (int j=0; j<num_ants/num_procs; j++) {
      sum = sum + myAnts[j];
    }
    // Sum of my ants' positions / number of ants I have = my local average
    myAvg = sum / (num_ants/num_procs);

    /*
     * Center of the colony = sum of all positions / num_ants.
     * Here every process computes the mean of its own ants and the center is
     * the mean of the local means. It is exact, not an approximation, because
     * every process holds the same number of ants k = num_ants / num_procs:
     *   (S1/k + ... + Sp/k) / p = (S1 + ... + Sp) / (k * p) = total / num_ants
     * with Si = sum of the positions held by process i and p = num_procs.
     */
    MPI_Allreduce(&myAvg, &avg, 1, MPI_FLOAT, MPI_SUM, MPI_COMM_WORLD); // sum of the local averages
    /*
     * NOTE: Allreduce and not Reduce: the center goes to ALL the processes,
     * each one needs it to compute F2 for its own ants.
     * Center = sum of the local averages / number of processes.
     */
    center = avg / num_procs;
    if (rank == 0) {
      printf("Iteration: %d - Average position: %f\n", iter, center);
    }

    /*
     * NOTE: how an ant moves. The sign of (target - A) is the direction, so the
     * two forces are always added: no if, no ants vector sorting, each ant on its own.
     *
     *   0                 380       400       430              1000
     *   |------------------C---------A---------F------------------|
     *                       <---F2---+---F1--->
     *   A = ant, C = center of the colony, F = nearest food source
     *
     *   F1 = 0.01  * (F - A) = +0.30
     *   F2 = 0.012 * (C - A) = -0.24
     *   new A = A + F1 + F2  = 400.06
     *
     * The distance without sign, |F - A|, only to choose the nearest food.
     */
    for (int i=0; i<num_ants/num_procs; i++) {
      float ant = myAnts[i];
      /*
       * NOTE: nearest food. The distances are compared in ABSOLUTE VALUE, and only
       * to choose the source. What we keep is the POSITION of that source
       * (nearest_food): the sign of F1 comes from (nearest_food - ant), not from
       * the distance. Start from food 0, then loop from the second element.
       */
      float nearest_food = food_sources[0];
      float nearest_food_distance = myAnts[i] - food_sources[0];
      for (int j=1; j<num_food_sources; j++) {
        float candidate_min_distance_to_food = myAnts[i] - food_sources[j];
        if (fabsf(candidate_min_distance_to_food) < fabsf(nearest_food_distance)) {
          nearest_food = food_sources[j];
          nearest_food_distance = candidate_min_distance_to_food;
        }
      }

      float F1 = 0.01 * (nearest_food - ant);
      float F2 = 0.012 * (center - ant);
      myAnts[i] += F1 + F2;
    }
  }

  // Free memory
  if (rank == 0) free(ants);
  free(myAnts);
  free(food_sources);

  MPI_Finalize();
  return 0;
}
