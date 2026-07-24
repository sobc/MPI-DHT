# MPI-DHT

A distributed hash table (DHT) implementation based on MPI One-Sided
Communication (RMA). The primary and standard way to use this library is via the
`MPIDHT` targets. For convenience, a UCX-based implementation (`LUCX::UCX`) is
also provided.

## Table of Contents

- [MPI-DHT](#mpi-dht)
  - [Table of Contents](#table-of-contents)
  - [Dependencies](#dependencies)
  - [Installation \& Integration](#installation--integration)
  - [Usage](#usage)
    - [MPIDHT Variants](#mpidht-variants)
    - [UCX Implementation (Convenience)](#ucx-implementation-convenience)
  - [Test Applications](#test-applications)
  - [Remarks](#remarks)

## Dependencies

- **MPI Implementation** (e.g., OpenMPI, MPICH) — Required for standard MPIDHT
  operation.
- **UCX (Unified Communication X)** — Optional, only required if building with `-DDHT_BUILD_WITH_UCX=ON`.
- **xxHash** — Optional, required to build the test applications.

## Installation & Integration

The easiest way to integrate MPI-DHT into your project is to add this repository
as a `git submodule` or subdirectory and use CMake.

In your `CMakeLists.txt`:

```cmake
add_subdirectory(path/to/mpidht EXCLUDE_FROM_ALL)

# Add your target
add_executable(your_target main.c)

# Link against one of the standard MPIDHT targets (recommended):
#   - MPIDHT::coarse     (Coarse-grained window locking)
#   - MPIDHT::fine       (Fine-grained bucket locking via Compare-and-Swap)
#   - MPIDHT::accumulate (Supports atomic accumulate callbacks)
#   - MPIDHT::nolock     (Lock-free with checksum validation)
target_link_libraries(your_target PRIVATE MPIDHT::fine)

# Alternatively, for convenience, you can enable UCX (-DDHT_BUILD_WITH_UCX=ON) and link:
# target_link_libraries(your_target PRIVATE LUCX::UCX)
```

## Usage

Basic steps to interact with the DHT:

1. Define a hash function and initialize a `DHT_init` struct with your table dimensions and parameters.
2. Create the DHT instance using `DHT_create()`.
3. Read, write, or accumulate entries using `DHT_read()`, `DHT_write()`, or `DHT_write_accumulate()`.
4. Destroy the DHT instance using `DHT_free()`.

Run your MPI application using `mpirun`:
```bash
mpirun -n 4 ./your_target
```

### MPIDHT Variants

MPI-DHT provides several variants tailored for different locking strategies and concurrency requirements:

| Target               | Description                                                                           |
| :------------------- | :------------------------------------------------------------------------------------ |
| `MPIDHT::coarse`     | Standard coarse-grained MPI window locking (`MPI_Win_lock`).                          |
| `MPIDHT::fine`       | Fine-grained per-bucket locking using atomic CAS operations (`MPI_Compare_and_swap`). |
| `MPIDHT::accumulate` | Supports customized atomic accumulate updates via `DHT_write_accumulate()`.           |
| `MPIDHT::nolock`     | Lock-free reading/writing with checksum verification for data integrity.              |

### UCX Implementation (Convenience)

For applications specifically built on UCX primitives, the `LUCX::UCX` library
target is provided for convenience. It uses direct UCX communications and
includes helper bootstrap functions such as `ucx_worker_bootstrap_mpi` to
exchange endpoint addresses.

By default, building with UCX is disabled (`DHT_BUILD_WITH_UCX=OFF`). To enable building the UCX library target and its test executable (`ReadWrite`), pass `-DDHT_BUILD_WITH_UCX=ON` to CMake:

```bash
cmake -B build -DDHT_BUILD_WITH_UCX=ON
```

## Test Applications

When `xxHash` is installed on your system, building the project with CMake
automatically compiles the test applications located in `test/`. Each test
binary evaluates a specific variant of the DHT:

| Test Executable                                | Target Tested        | Source File               |
| :--------------------------------------------- | :------------------- | :------------------------ |
| `ReadWriteFineLock`                            | `MPIDHT::fine`       | `test/testReadWriteMPI.c` |
| `ReadWriteOld`                                 | `MPIDHT::coarse`     | `test/testReadWriteMPI.c` |
| `ReadWriteAcc`                                 | `MPIDHT::accumulate` | `test/testReadWriteMPI.c` |
| `ReadWriteNoLock`                              | `MPIDHT::nolock`     | `test/testReadWriteMPI.c` |
| `ReadWrite` (requires `DHT_BUILD_WITH_UCX=ON`) | `LUCX::UCX`          | `test/testReadWrite.c`    |

Run test executables using `mpirun`:
```bash
mpirun -n 2 ./build/test/ReadWriteFineLock
mpirun -n 2 ./build/test/ReadWriteAcc
```

## Remarks

- When running with UCX hardware acceleration or high-speed networks (e.g.,
  InfiniBand), ensure your environment variables (such as `UCX_NET_DEVICES` or
  `UCX_TLS`) are configured for optimal one-sided RDMA performance.
- To achieve hardware acceleration of MPI atomic operations, you may need to
  advise your MPI implementation to do so. For example, with Open MPI 5+:
  ```bash
  export OMPI_MCA_osc=ucx
  export OMPI_MCA_osc_ucx_acc_single_intrinsic=1

  mpirun -n 4 ./your_target
  ```
- When using `MPIDHT::accumulate`, register your custom accumulate callback via
  `DHT_set_accumulate_callback()`.
