# One executable per C file in this folder.
# To run a program with several processes build the target run_<name> (for example run_ring):
# it starts "mpirun -np NP" from this folder. NP is 4, change it with -DNP=8.
cmake_minimum_required(VERSION 3.20)
project(nsds_mpi C)
set(CMAKE_C_STANDARD 11)

find_package(MPI REQUIRED)
set(NP 4 CACHE STRING "Number of MPI processes used by the run_* targets")

file(GLOB SOURCES CONFIGURE_DEPENDS *.c)
foreach(source ${SOURCES})
    get_filename_component(name ${source} NAME_WE)
    add_executable(${name} ${source})
    target_link_libraries(${name} PRIVATE MPI::MPI_C m)
    add_custom_target(run_${name}
            COMMAND ${MPIEXEC_EXECUTABLE} ${MPIEXEC_NUMPROC_FLAG} ${NP} $<TARGET_FILE:${name}>
            WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
            DEPENDS ${name}
            USES_TERMINAL)
endforeach()
