/*
** Copyright (C) 2017-2021 Max Luebke (University of Potsdam)
**
** POET is free software; you can redistribute it and/or modify it under the
** terms of the GNU General Public License as published by the Free Software
** Foundation; either version 2 of the License, or (at your option) any later
** version.
**
** POET is distributed in the hope that it will be useful, but WITHOUT ANY
** WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR
** A PARTICULAR PURPOSE. See the GNU General Public License for more details.
**
** You should have received a copy of the GNU General Public License along with
** this program; if not, write to the Free Software Foundation, Inc., 51
** Franklin Street, Fifth Floor, Boston, MA 02110-1301, USA.
*/

/**
 * @file PHT.h
 * @author Max Lübke (mluebke@uni-potsdam.de)
 * @brief API to interact with the PHT
 * @version 0.1
 * @date 16 Nov 2017
 *
 * This file implements the creation of a PHT by using the MPI
 * one-sided-communication. There is also the possibility to write or read data
 * from or to the PHT. In addition, the current state of the PHT can be written
 * to a file and read in again later.
 */

#ifndef PHT_H
#define PHT_H

#include <mpi.h>
#include <stdbool.h>
#include <stdint.h>
#include <sys/types.h>

/** Returned if some error in MPI routine occurs. */
#define PHT_UCX_ERROR -1
/** Returned by a call of PHT_read if no bucket with given key was found. */
#define PHT_READ_MISS -2
/** Returned by PHT_read if a corrupt bucket was identified (checksum mismatch).
 */
#define PHT_READ_CORRUPT -3
/** Returned by PHT_read if an already invalid marked bucket was read. */
#define PHT_READ_INVALID -4
/** Returned by PHT_write if a bucket was evicted. */
#define PHT_WRITE_SUCCESS_WITH_EVICTION -5
#define PHT_NO_FREE_SLOT -6
/** Returned when no errors occured. */
#define PHT_SUCCESS 0

/** Returned by PHT_from_file if the given file does not match expected file. */
#define PHT_WRONG_FILE -11
/** Returned by PHT file operations if MPI file operation fails. */
#define PHT_FILE_IO_ERROR -12
/** Returned by PHT file operations if error occured in MPI_Read operation. */
#define PHT_FILE_READ_ERROR -13
/** Returned by PHT file operations if error occured in MPI_Write operation. */
#define PHT_FILE_WRITE_ERROR -14

/** Returned if no more memory is available. */
#define PHT_NO_MEM -15

/** Returned if function is not implemented. */
#define PHT_NOT_IMPLEMENTED -32

#define PHT_INIT_ERROR -33

/** Size of the file header in byte. */
#define PHT_FILEHEADER_SIZE 8

#if defined(c_plusplus) || defined(__cplusplus)
extern "C" {
#endif

/**
 * Struct which serves as a handler or so called \a PHT-object. Will
 * be created by PHT_create and must be passed as a parameter to every following
 * function. Stores all relevant data.
 * Do not touch outside PHT functions!
 */
typedef struct {
  MPI_Win window;
  /** Allocated memory on which the MPI window was created. */
  void *mem_alloc;
  MPI_Comm comm;
  /** Size of the MPI communicator respectively all participating processes. */
  int comm_size;
  uint64_t displacement;
  /** Size of the data of a bucket entry in byte. */
  int data_size;
  /** Size of the key of a bucket entry in byte. */
  int key_size;
  /** Count of buckets for each process. */
  unsigned int bucket_count;
  /** Pointer to a hashfunction. */
  uint64_t (*hash_func)(int, const void *);
  /** Pre-allocated memory where a bucket can be received. */
  void *recv_entry;
  /** Pre-allocated memory where a bucket to send can be stored. */
  void *send_entry;
  /** Count of retries if checksum fails. */
  uint32_t chksum_retries;
  /** Count of possible indeces. */
  unsigned int index_count;
  /** Count of bits to shift index. */
  unsigned char index_shift;
  /** Count of bits to shift rank. */
  unsigned char rank_shift;

  uint8_t padding;

  uint32_t slots;
#ifdef PHT_STATISTICS
  /** Detailed statistics of the usage of the PHT. */
  struct PHT_stats {
    /** Count of writes to specific process this process did. */
    int64_t *writes_local;
    /** Writes after last call of PHT_print_statistics. */
    int old_writes;
    /** How many read misses occur? */
    int read_misses;
    /** How many buckets where evicted? */
    int evictions;
    /** How many calls of PHT_write() did this process? */
    int w_access;
    /** How many calls of PHT_read() did this process? */
    int r_access;

    uint64_t *index_usage;
  } stats;
#endif
} PHT;

/**
 * @brief Creates a new Distributed Hash Table (PHT) instance.
 *
 * @param key_size Size of the keys in bytes.
 * @param value_size Size of the values in bytes.
 * @param bucket_count Number of buckets in the hash table.
 * @param hash_func Pointer to the hash function used for hashing keys.
 * @param comm MPI communicator for the PHT.
 * @param slots Number of slots in each bucket.
 * @return Pointer to the created PHT instance.
 */
int PHT_create(uint32_t key_size, uint32_t value_size, uint32_t bucket_count,
               uint32_t slots, uint64_t (*hash_func)(int, const void *),
               MPI_Comm comm, PHT *table);

/**
 * @brief Read data from PHT.
 *
 * At the beginning, the target process and all possible indices are determined.
 * After that a SHARED lock on the address window for read access is done
 * and the first entry is retrieved. Now the received key is compared
 * with the key passed to the function. If they coincide the correct data
 * was found. If not it continues with the next index. If the last
 * possible bucket is reached and the keys still do not match the read
 * error counter is incremented. After the window has been released
 * again, the function returns with a corresponding return value (read
 * error or error-free read). The data to be read out is also written to
 * the memory area of the passed pointer.
 *
 * @param table Pointer to the \a PHT-object.
 * @param key Pointer to the key.
 * @param destination Pointer to memory area where retreived data should be
 * stored.
 * @return int Returns either PHT_SUCCESS on success or correspondending error
 * value on read miss or error.
 */
int PHT_read(PHT *table, const void *key, void *destination,
             uint32_t *slots_read);

int PHT_read_location(PHT *table, uint32_t proc, uint32_t index,
                      void *destination);

/**
 * @brief Writes data to the PHT table and accumulates the values.
 *
 * This function writes the specified data to the PHT table and accumulates the
 * values with the existing data at the specified key. The function returns the
 * result of the accumulation operation.
 *
 * @param table The PHT table.
 * @param key The key to write the data to.
 * @param send_size The size of the data to send.
 * @param data The data to write.
 * @param proc The process ID of the destination process.
 * @param index The index of the destination bucket.
 * @param callback_ret Pointer to store the result of the callback function.
 *
 * @return The result of the accumulation operation.
 */
int PHT_write(PHT *table, const void *key, void *data, uint32_t *proc,
              uint32_t *index);

/**
 * @brief Write current state of PHT to file.
 *
 * All contents are written as a memory dump, so that no conversion takes place.
 * First, an attempt is made to open or create a file. If this is successful the
 * file header consisting of data and key size is written. Then each process
 * reads its memory area of the PHT and each bucket that was marked as written
 * is added to the file using MPI file operations.
 *
 * @param table Pointer to the \a PHT-object.
 * @param filename Name of the file to write to.
 * @return int Returns PHT_SUCCESS on succes, PHT_FILE_IO_ERROR if file can't be
 * opened/closed or PHT_WRITE_ERROR if file is not writable.
 */
int PHT_to_file(PHT *table, const char *filename);

/**
 * @brief Read state of PHT from file.
 *
 * One needs a previously written PHT file (by PHT_from_file).
 * First of all, an attempt is made to open the specified file. If this is
 * succeeded the file header is read and compared with the current values of the
 * PHT. If the data and key sizes do not differ, one can continue. Each process
 * reads one line of the file and writes it to the PHT with PHT_write. This
 * happens until no more lines are left. The writing is done by the
 * implementation of PHT_write.
 *
 * @param table Pointer to the \a PHT-object.
 * @param filename Name of the file to read from.
 * @return int Returns PHT_SUCCESS on succes, PHT_FILE_IO_ERROR if file can't be
 * opened/closed, PHT_READ_MISS if file is not readable or PHT_WRONG_FILE if
 * file doesn't match expectation. This is possible if the data size or key size
 * is different.
 */
int PHT_from_file(PHT *table, const char *filename);

/**
 * @brief Frees the memory allocated for the PHT data structure and releases
 * the UCX resources.
 *
 * @param table A pointer to the PHT data structure.
 * @param chksum_retries A pointer to a variable that will receive the total
 * number of times the checksum verification failed during a write operation.
 * Can be NULL if the number of checksum retries is not needed.
 *
 * @return UCS_OK on success, or an error code on failure.
 */
int PHT_free(PHT *table, uint32_t *chksum_retries);

/**
 * @brief Prints a table with statistics about current use of PHT.
 *
 * These statistics are from each participated process and also summed up over
 * all processes. Detailed statistics are:
 *  -# occupied buckets (in respect to the memory of this process)
 *  -# free buckets (in respect to the memory of this process)
 *  -# calls of PHT_write (w_access)
 *  -# calls of PHT_read (r_access)
 *  -# read misses (see PHT_READ_MISS)
 *  -# collisions (see PHT_WRITE_SUCCESS_WITH_EVICTION)
 * 3-6 will reset with every call of this function finally the amount of new
 * written entries is printed out (since the last call of this funtion).
 *
 * This is done by collective MPI operations with the root process with rank 0,
 * which will also print a table with all informations to stdout.
 *
 * Also, as this function was implemented for a special case (POET project) one
 * need to define PHT_STATISTICS to the compiler macros to use this
 * function (eg. <emph>gcc -DPHT_STATISTICS ... </emph>).
 * @param table Pointer to the \a PHT-object.
 * @return int Returns PHT_SUCCESS on success or PHT_UCX_ERROR on internal MPI
 * error.
 */
int PHT_print_statistics(PHT *table);

#if defined(c_plusplus) || defined(__cplusplus)
}
#endif

#endif /* PHT_H */
