/*  vim:expandtab:shiftwidth=2:tabstop=2:smarttab:
 *
 *  Libmemcached library
 *
 *  Copyright (C) 2011 Data Differential, http://datadifferential.com/
 *  Copyright (C) 2006-2009 Brian Aker All rights reserved.
 *
 *  Redistribution and use in source and binary forms, with or without
 *  modification, are permitted provided that the following conditions are
 *  met:
 *
 *      * Redistributions of source code must retain the above copyright
 *  notice, this list of conditions and the following disclaimer.
 *
 *      * Redistributions in binary form must reproduce the above
 *  copyright notice, this list of conditions and the following disclaimer
 *  in the documentation and/or other materials provided with the
 *  distribution.
 *
 *      * The names of its contributors may not be used to endorse or
 *  promote products derived from this software without specific prior
 *  written permission.
 *
 *  THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 *  "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 *  LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 *  A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 *  OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 *  SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 *  LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 *  DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 *  THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 *  (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 *  OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 */

#include <libmemcached/common.h>
#include <libmemcached/string.hpp>
#include <mpi.h>
#include <time.h>
#include <vector>

#define DPU_RANK 0
#ifndef ENABLE_GET_NOTICE_TIMING
#define ENABLE_GET_NOTICE_TIMING 0
#endif

#if ENABLE_GET_NOTICE_TIMING
struct get_notice_stats {
    unsigned long long messages, keys, recv_ns, process_ns;
};
struct get_notice_scope {
    bool active;
    int target_rank, response_rank;
    get_notice_stats notices[2];
    unsigned long long batch_recv_ns, batch_keys;
};
static thread_local get_notice_scope get_notices = {};
static thread_local get_notice_stats notice_totals[3][2] = {};
static thread_local unsigned long long notice_get_counts[3] = {};
static thread_local unsigned long long notified_get_counts[3] = {};

static unsigned long long notice_elapsed_ns(const timespec &start, const timespec &end) {
    return (unsigned long long)((end.tv_sec - start.tv_sec) * 1000000000LL
        + end.tv_nsec - start.tv_nsec);
}

static void record_get_notice(int type, unsigned long long keys,
                              unsigned long long total_ns, unsigned long long recv_ns) {
    get_notice_stats &stats = get_notices.notices[type];
    stats.messages++;
    stats.keys += keys;
    stats.recv_ns += recv_ns;
    stats.process_ns += total_ns - recv_ns;
}
#endif

extern "C" LIBMEMCACHED_API void memcached_reset_get_notice_timing(void) {
#if ENABLE_GET_NOTICE_TIMING
    get_notices = {};
    memset(notice_totals, 0, sizeof(notice_totals));
    memset(notice_get_counts, 0, sizeof(notice_get_counts));
    memset(notified_get_counts, 0, sizeof(notified_get_counts));
#endif
}

extern "C" LIBMEMCACHED_API void memcached_notice_wait_begin(int target_rank) {
#if ENABLE_GET_NOTICE_TIMING
    get_notices = {};
    get_notices.active = true;
    get_notices.target_rank = target_rank;
    get_notices.response_rank = -1;
#else
    (void)target_rank;
#endif
}

extern "C" LIBMEMCACHED_API void memcached_notice_wait_end(void) {
#if ENABLE_GET_NOTICE_TIMING
    if (!get_notices.active) return;
    if (get_notices.response_rank >= 0) {
        int group = get_notices.target_rank == DPU_RANK
            ? (get_notices.response_rank == DPU_RANK ? 0 : 2) : 1;
        notice_get_counts[group]++;
        if (get_notices.notices[0].messages || get_notices.notices[1].messages)
            notified_get_counts[group]++;
        for (int type = 0; type < 2; type++) {
            get_notice_stats &total = notice_totals[group][type];
            const get_notice_stats &one = get_notices.notices[type];
            total.messages += one.messages;
            total.keys += one.keys;
            total.recv_ns += one.recv_ns;
            total.process_ns += one.process_ns;
        }
    }
    get_notices.active = false;
#endif
}

extern "C" LIBMEMCACHED_API void memcached_print_get_notice_timing(int rank) {
#if ENABLE_GET_NOTICE_TIMING
    const char *paths[] = {"dpu_hit", "server", "forwarding"};
    const char *types[] = {"batch", "invalidate"};
    for (int group = 0; group < 3; group++) {
        printf("[CLIENT GET NOTICE] rank=%d path=%s gets=%llu notified_gets=%llu\n",
            rank, paths[group], notice_get_counts[group], notified_get_counts[group]);
        for (int type = 0; type < 2; type++) {
            const get_notice_stats &stats = notice_totals[group][type];
            unsigned long long total = stats.recv_ns + stats.process_ns;
            printf("[CLIENT GET NOTICE TIME] rank=%d path=%s type=%s messages=%llu keys=%llu recv_ns=%llu process_ns=%llu total_ns=%llu avg_notice_ns=%.2f\n",
                rank, paths[group], types[type], stats.messages, stats.keys,
                stats.recv_ns, stats.process_ns, total,
                stats.messages ? (double)total / stats.messages : 0.0);
        }
    }
#else
    (void)rank;
#endif
}

#define ENABLE_CACHE_BATCH_TIMING 0
#if ENABLE_CACHE_BATCH_TIMING
static unsigned long long cache_batch_calls = 0;
static unsigned long long cache_batch_keys = 0;
static unsigned long long cache_batch_register_ns = 0;
#endif

extern "C" LIBMEMCACHED_API void memcached_print_cache_batch_timing(int rank) {
#if ENABLE_CACHE_BATCH_TIMING
    double average_batch_ns = 0.0;
    double average_key_ns = 0.0;
    if (cache_batch_calls > 0) {
        average_batch_ns = (double)cache_batch_register_ns / cache_batch_calls;
    }
    if (cache_batch_keys > 0) {
        average_key_ns = (double)cache_batch_register_ns / cache_batch_keys;
    }
    printf("[CLIENT BATCH REGISTER] rank=%d batches=%llu keys=%llu total_ns=%llu avg_batch_ns=%.2f avg_key_ns=%.2f\n",
        rank, cache_batch_calls, cache_batch_keys, cache_batch_register_ns,
        average_batch_ns, average_key_ns);
#else
    (void)rank;
#endif
}

extern "C" void measure_latency_end(int source_rank);
extern "C" void measure_get_phase_begin(int phase);
extern "C" void measure_get_phase_end(int phase);
extern "C" void measure_latency_start(void);

//DPU LRU Eviction으로 인한 Client측의 Lookup table 삭제 처리가 필요
static void (*evict_handler)(const char *, size_t) = NULL;
static void (*cache_handler)(const char *, size_t) = NULL;

extern "C" LIBMEMCACHED_API void memcached_set_cache_handler(void (*handler)(const char *, size_t)) {
    cache_handler = handler;
}

extern "C" LIBMEMCACHED_API memcached_return_t memcached_receive_cache_batch(MPI_Status *status) {
    int bytes = 0;
    MPI_Get_count(status, MPI_BYTE, &bytes);
    int first_server = dpu_size;
    bool from_server = status->MPI_SOURCE >= first_server &&
        status->MPI_SOURCE < first_server + server_size;
    if ((status->MPI_SOURCE != DPU_RANK && !from_server) || status->MPI_TAG != CACHE_BATCH_NOTICE_TAG ||
        bytes < (int)sizeof(uint32_t)) {
        return MEMCACHED_PROTOCOL_ERROR;
    }
    static thread_local std::vector<unsigned char> message;
    if (message.size() < (size_t)bytes) {
        message.resize(bytes);
    }
#if ENABLE_GET_NOTICE_TIMING
    timespec notice_recv_start, notice_recv_end;
    if (get_notices.active) clock_gettime(CLOCK_MONOTONIC, &notice_recv_start);
#endif
    int error = MPI_Recv(message.data(), bytes, MPI_BYTE, status->MPI_SOURCE,
        status->MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
#if ENABLE_GET_NOTICE_TIMING
    if (get_notices.active) {
        clock_gettime(CLOCK_MONOTONIC, &notice_recv_end);
        get_notices.batch_recv_ns = notice_elapsed_ns(notice_recv_start, notice_recv_end);
    }
#endif
    if (error != MPI_SUCCESS) return MEMCACHED_UNKNOWN_READ_FAILURE;
    uint32_t count;
    memcpy(&count, message.data(), sizeof(count));
    const uint32_t packed_flag = UINT32_C(0x80000000);
    bool packed = (count & packed_flag) != 0;
    count &= ~packed_flag;
#if ENABLE_GET_NOTICE_TIMING
    if (get_notices.active) get_notices.batch_keys = count;
#endif
    size_t minimum_entry = packed ? sizeof(uint16_t) + 1 : sizeof(evict_req_t);
    if (count > ((size_t)bytes - sizeof(count)) / minimum_entry) {
        return MEMCACHED_PROTOCOL_ERROR;
    }
    size_t offset = sizeof(count);
    for (uint32_t i = 0; i < count; i++) {
        if ((size_t)bytes - offset < sizeof(uint16_t)) {
            return MEMCACHED_PROTOCOL_ERROR;
        }
        uint16_t length;
        memcpy(&length, message.data() + offset, sizeof(length));
        offset += sizeof(length);
        if (length == 0 || length > sizeof(((evict_req_t *)0)->key) ||
            length > (size_t)bytes - offset) {
            return MEMCACHED_PROTOCOL_ERROR;
        }
        offset += packed ? length : sizeof(evict_req_t) - sizeof(length);
    }
    if (packed && offset != (size_t)bytes) {
        return MEMCACHED_PROTOCOL_ERROR;
    }
    if (cache_handler == NULL) return MEMCACHED_SUCCESS;
#if ENABLE_CACHE_BATCH_TIMING
    struct timespec register_start, register_end;
    clock_gettime(CLOCK_MONOTONIC, &register_start);
#endif
    offset = sizeof(count);
    for (uint32_t i = 0; i < count; i++) {
        uint16_t length;
        memcpy(&length, message.data() + offset, sizeof(length));
        offset += sizeof(length);
        cache_handler((const char *)message.data() + offset, length);
        offset += packed ? length : sizeof(evict_req_t) - sizeof(length);
    }
#if ENABLE_CACHE_BATCH_TIMING
    clock_gettime(CLOCK_MONOTONIC, &register_end);
    long long elapsed_ns =
        (long long)(register_end.tv_sec - register_start.tv_sec) * 1000000000LL
        + (long long)(register_end.tv_nsec - register_start.tv_nsec);
    cache_batch_register_ns += (unsigned long long)elapsed_ns;
    cache_batch_calls++;
    cache_batch_keys += count;
#endif
    return MEMCACHED_SUCCESS;
}

extern "C" LIBMEMCACHED_API void memcached_set_evict_handler( void (*handler)(const char *, size_t)) {
    evict_handler = handler;
}

static memcached_return_t textual_value_fetch(memcached_instance_st* instance,
                                              char *buffer,
                                              memcached_result_st *result)
{
#if ENABLE_PRINT
  printf("libmemcached/response.cc - textual_value_fetch()\n");
#endif
  char *next_ptr;
  ssize_t read_length= 0;
  size_t value_length;

  WATCHPOINT_ASSERT(instance->root);
  char *end_ptr= buffer + MEMCACHED_DEFAULT_COMMAND_SIZE;

  memcached_result_reset(result);

  char *string_ptr= buffer;
  string_ptr+= 6; /* "VALUE " */


  // Just used for cases of AES decrypt currently
  memcached_return_t rc= MEMCACHED_SUCCESS;

  /* We load the key */
  {
    char *key= result->item_key;
#if ENABLE_PRINT
    printf("\t textual_value_fetch - key : %s\n", key);
#endif
    result->key_length= 0;

    for (ptrdiff_t prefix_length= memcached_array_size(instance->root->_namespace); !(iscntrl(*string_ptr) || isspace(*string_ptr)) ; string_ptr++)
    {
      if (prefix_length == 0)
      {
        *key= *string_ptr;
        key++;
        result->key_length++;
      }
      else
        prefix_length--;
    }
    result->item_key[result->key_length]= 0;
  }

  if (end_ptr == string_ptr)
  {
    goto read_error;
  }
#if ENABLE_PRINT
  printf("libmemcached/response.cc - textual_value_fetch()2\n");
#endif
  /* Flags fetch move past space */
  string_ptr++;
  if (end_ptr == string_ptr)
  {
    goto read_error;
  }

  for (next_ptr= string_ptr; isdigit(*string_ptr); string_ptr++) {};
  errno= 0;
  result->item_flags= (uint32_t) strtoul(next_ptr, &string_ptr, 10);

  if (errno != 0 or end_ptr == string_ptr)
  {
    goto read_error;
  }
#if ENABLE_PRINT
  printf("libmemcached/response.cc - textual_value_fetch()3\n");
#endif
  /* Length fetch move past space*/
  string_ptr++;
  if (end_ptr == string_ptr)
  {
    goto read_error;
  }

  for (next_ptr= string_ptr; isdigit(*string_ptr); string_ptr++) {};
  errno= 0;
  value_length= (size_t)strtoull(next_ptr, &string_ptr, 10);

  if (errno != 0 or end_ptr == string_ptr)
  {
    goto read_error;
  }
#if ENABLE_PRINT
  printf("libmemcached/response.cc - textual_value_fetch()4\n");
#endif
  /* Skip spaces */
  if (*string_ptr == '\r')
  {
    /* Skip past the \r\n */
    string_ptr+= 2;
  }
  else
  {
    string_ptr++;
    for (next_ptr= string_ptr; isdigit(*string_ptr); string_ptr++) {};
    errno= 0;
    result->item_cas= strtoull(next_ptr, &string_ptr, 10);
  }

  if (errno != 0 or end_ptr < string_ptr)
  {
    goto read_error;
  }
#if ENABLE_PRINT
  printf("libmemcached/response.cc - textual_value_fetch()5\n");
#endif
  /* We add two bytes so that we can walk the \r\n */
  if (memcached_failed(memcached_string_check(&result->value, value_length +2)))
  {
    return memcached_set_error(*instance, MEMCACHED_MEMORY_ALLOCATION_FAILURE, MEMCACHED_AT);
  }

  {
    char *value_ptr= memcached_string_value_mutable(&result->value);
#if ENABLE_PRINT
    printf("\t textual_value_fetch - value_ptr : %s\n", value_ptr);
#endif
    /*
      We read the \r\n into the string since not doing so is more
      cycles then the waster of memory to do so.

      We are null terminating through, which will most likely make
      some people lazy about using the return length.
    */
    size_t to_read= (value_length) + 2;
    memcached_return_t rrc= memcached_io_read(instance, value_ptr, to_read, read_length);
    if (memcached_failed(rrc) and rrc == MEMCACHED_IN_PROGRESS)
    {
      memcached_quit_server(instance, true);
      return memcached_set_error(*instance, MEMCACHED_IN_PROGRESS, MEMCACHED_AT);
    }
    else if (memcached_failed(rrc))
    {
      return rrc;
    }
  }

  if (read_length != (ssize_t)(value_length + 2))
  {
    goto read_error;
  }

  /* This next bit blows the API, but this is internal....*/
  {
    char *char_ptr;
    char_ptr= memcached_string_value_mutable(&result->value);
#if ENABLE_PRINT
    printf("\t textual_value_fetch - char_ptr : %s\n", char_ptr);
#endif
    char_ptr[value_length]= 0;
    char_ptr[value_length +1]= 0;
    memcached_string_set_length(&result->value, value_length);
  }

  if (memcached_is_encrypted(instance->root) and memcached_result_length(result))
  {
    hashkit_string_st *destination;

    if ((destination= hashkit_decrypt(&instance->root->hashkit,
                                      memcached_result_value(result), memcached_result_length(result))) == NULL)
    {
      rc= memcached_set_error(*instance->root, MEMCACHED_FAILURE, 
                              MEMCACHED_AT, memcached_literal_param("hashkit_decrypt() failed"));
    }
    else
    {
      memcached_result_reset_value(result);
      if (memcached_failed(memcached_result_set_value(result, hashkit_string_c_str(destination), hashkit_string_length(destination))))
      {
        rc= memcached_set_error(*instance->root, MEMCACHED_FAILURE, 
                                MEMCACHED_AT, memcached_literal_param("hashkit_decrypt() failed"));
      }
    }

    if (memcached_failed(rc))
    {
      memcached_result_reset(result);
    }
    hashkit_string_free(destination);
  }
#if ENABLE_PRINT
  printf("libmemcached/response.cc - textual_value_fetch() return\n");
#endif
  return rc;

read_error:
  memcached_io_reset(instance);

  return MEMCACHED_PARTIAL_READ;
}

#if ENABLE_MPI_FUNCTIONS

static memcached_return_t get_binary_value_fetch(memcached_instance_st* instance, memcached_result_st *result, MPI_Status *status){
  client_bin_get_resp_t resp;
  int count = 0;

  //앞전에 textual_read_one_response에서 MPI_Probe 후 여기서 마저 Recv 진행
  MPI_Get_count(status, MPI_BYTE, &count);

  if (count != (int)sizeof(resp)) {
    //printf("count : %d / resp : %d\n", count, (int)sizeof(resp));
    return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
  }

  measure_get_phase_begin(4); // GET response Recv
  int err = MPI_Recv(&resp, sizeof(resp), MPI_BYTE, status->MPI_SOURCE, status->MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
  measure_get_phase_end(4);
  

  if (err != MPI_SUCCESS) {
    return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
  }

  measure_latency_end(status->MPI_SOURCE);

  if (resp.result != BIN_VALUE) { //만약 응답 구조체에 result값이 VALUE값이 아닌 다른 변수면 그냥 END
    // printf("resp.result : %d | status->MPI_SOURCE : %d | MPI_TAG : %d\n", resp.result, status->MPI_SOURCE, status->MPI_TAG);
    // printf("resp.key : %*.s\n", resp.key_len, resp.key);
    // printf("resp.val : %*.s\n", resp.value_len, resp.value);

    
    return MEMCACHED_END;
  }

#if ENABLE_GET_NOTICE_TIMING
  if (get_notices.active) get_notices.response_rank = status->MPI_SOURCE;
#endif

  memcached_result_reset(result); //응답 메세지에 있는 결과값들 받아낼 result 변수 초기화

  //받았던 응답 구조체 값을 result에 옮기기
  result->item_flags = resp.flag;
  result->key_length = resp.key_len;
  memcpy(result->item_key, resp.key, resp.key_len);
  result->item_key[resp.key_len] = '\0';

  if (memcached_failed(memcached_string_check(&result->value, resp.value_len + 1))) {
    return memcached_set_error(*instance, MEMCACHED_MEMORY_ALLOCATION_FAILURE, MEMCACHED_AT);
  }

  //내부에 쓰기 가능한 char 포인터를 가져오는 용도
  char *value_ptr = memcached_string_value_mutable(&result->value);
  memcpy(value_ptr, resp.value, resp.value_len); //value 옮기기
  value_ptr[resp.value_len] = '\0';
  memcached_string_set_length(&result->value, resp.value_len);

  // printf("[client] GET_RESP source=%d result=%u key=%.*s value_len=%u flag=%u\n",
  //      status->MPI_SOURCE,
  //      resp.result,
  //      resp.key_len,
  //      resp.key,
  //      resp.value_len,
  //      resp.flag);

  return MEMCACHED_SUCCESS;
}


static memcached_return_t set_binary_set_response_fetch(memcached_instance_st* instance,
                                                           MPI_Status *status)
{
    client_bin_set_resp_t resp;
    int count = 0;

    MPI_Get_count(status, MPI_BYTE, &count);
    if (count != (int)sizeof(resp)) {
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
    }
    int err = MPI_Recv(&resp, sizeof(resp), MPI_BYTE, 
                        status->MPI_SOURCE, status->MPI_TAG,
                        MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    // printf("[client] 서버에게 메세지 받음\n");
    if (err != MPI_SUCCESS) {
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
    }

    switch (resp.result) {
      case BIN_STORED:
          return MEMCACHED_STORED;

      case BIN_NOTSTORED:
          return MEMCACHED_NOTSTORED;

      default:
          return MEMCACHED_UNKNOWN_READ_FAILURE;
    }
}



#endif



static memcached_return_t textual_read_one_response(memcached_instance_st* instance,  char *buffer, const size_t buffer_length,  memcached_result_st *result){
size_t total_read;

#if ENABLE_MPI_FUNCTIONS
  MPI_Status mpi_status;
  MPI_Status *status= NULL;

  //MPI_Probe로 메세지 받기 시작
while (instance->read_buffer_length == 0){
    measure_get_phase_begin(1); // Probe, including waits for notices
    int probe_error = MPI_Probe(MPI_ANY_SOURCE, MPI_ANY_TAG,
                                MPI_COMM_WORLD, &mpi_status);
    measure_get_phase_end(1);
    if (probe_error != MPI_SUCCESS) return MEMCACHED_UNKNOWN_READ_FAILURE;
    if (mpi_status.MPI_TAG == CACHE_BATCH_NOTICE_TAG) {
        measure_get_phase_begin(2); // Batch receive and CBF registration
#if ENABLE_GET_NOTICE_TIMING
        timespec notice_start, notice_end;
        if (get_notices.active) {
            get_notices.batch_recv_ns = get_notices.batch_keys = 0;
            clock_gettime(CLOCK_MONOTONIC, &notice_start);
        }
#endif
        memcached_return_t batch_rc = memcached_receive_cache_batch(&mpi_status);
        measure_get_phase_end(2);
        if (batch_rc != MEMCACHED_SUCCESS) return batch_rc;
#if ENABLE_GET_NOTICE_TIMING
        if (get_notices.active) {
            clock_gettime(CLOCK_MONOTONIC, &notice_end);
            record_get_notice(0, get_notices.batch_keys,
                notice_elapsed_ns(notice_start, notice_end), get_notices.batch_recv_ns);
        }
#endif
        continue;
    }
    if (mpi_status.MPI_TAG == GET_RESP_TAG) {
        //printf("MPI_Probe, mpi_status.MPI_TAG : %d\n", mpi_status.MPI_TAG);
        return get_binary_value_fetch(instance, result, &mpi_status);
    }

    if (mpi_status.MPI_TAG == SET_RESP_TAG) {
      return set_binary_set_response_fetch(instance, &mpi_status);
    }

if(mpi_status.MPI_TAG == EVICT_REQ_TAG) {
        measure_get_phase_begin(3); // Invalidation receive and CBF deletion
#if ENABLE_GET_NOTICE_TIMING
        timespec notice_start, notice_recv_start, notice_recv_end, notice_end;
        if (get_notices.active) clock_gettime(CLOCK_MONOTONIC, &notice_start);
#endif
        evict_req_t resp;
        int count = 0;

        //앞전에 textual_read_one_response에서 MPI_Probe 후 여기서 마저 Recv 진행
        MPI_Get_count(&mpi_status, MPI_BYTE, &count);

#if ENABLE_GET_NOTICE_TIMING
        if (get_notices.active) clock_gettime(CLOCK_MONOTONIC, &notice_recv_start);
#endif
        int err = MPI_Recv(&resp, sizeof(resp), MPI_BYTE, mpi_status.MPI_SOURCE, mpi_status.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
#if ENABLE_GET_NOTICE_TIMING
        if (get_notices.active) clock_gettime(CLOCK_MONOTONIC, &notice_recv_end);
#endif
        if (err != MPI_SUCCESS) return MEMCACHED_UNKNOWN_READ_FAILURE;

        if (resp.key_len == 0 || resp.key_len > sizeof(resp.key)) {
            return MEMCACHED_PROTOCOL_ERROR;
        }

        if (evict_handler != NULL) {
          evict_handler(resp.key, resp.key_len);
        }
        measure_get_phase_end(3);
#if ENABLE_GET_NOTICE_TIMING
        if (get_notices.active) {
            clock_gettime(CLOCK_MONOTONIC, &notice_end);
            record_get_notice(1, 1, notice_elapsed_ns(notice_start, notice_end),
                notice_elapsed_ns(notice_recv_start, notice_recv_end));
        }
#endif
        continue;
    }

    status= &mpi_status;
    break;
  }

  //printf("server에게 받을듯, memcached_io_readline_with_status\n");
  memcached_return_t rc = memcached_io_readline_with_status(instance, buffer, buffer_length, total_read, status);
#else
  memcached_return_t rc = memcached_io_readline(instance, buffer, buffer_length, total_read);
#endif
  if (memcached_failed(rc)) {
    return rc;
  }
  assert(total_read);

  switch(buffer[0]){
  case 'V':
      // VALUE
      if (buffer[1] == 'A' and buffer[2] == 'L' and buffer[3] == 'U' and buffer[4] == 'E') {
        /* We add back in one because we will need to search for END */
        memcached_server_response_increment(instance);
        return textual_value_fetch(instance, buffer, result);
      }else if (buffer[1] == 'E' and buffer[2] == 'R' and buffer[3] == 'S' and buffer[4] == 'I' and buffer[5] == 'O' and buffer[6] == 'N') {
        // VERSION
        /* Find the space, and then move one past it to copy version */
        char *response_ptr= index(buffer, ' ');

        char *endptr;
        errno= 0;
        long int version= strtol(response_ptr, &endptr, 10);
        if (errno != 0 or version == LONG_MIN or version == LONG_MAX or version > UINT8_MAX or version == 0){
          instance->major_version= instance->minor_version= instance->micro_version= UINT8_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT, memcached_literal_param("strtol() failed to parse major version"));
        }
        instance->major_version= uint8_t(version);

        endptr++;
        errno= 0;
        version= strtol(endptr, &endptr, 10);
        if (errno != 0 or version == LONG_MIN or version == LONG_MAX or version > UINT8_MAX){
          instance->major_version= instance->minor_version= instance->micro_version= UINT8_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT, memcached_literal_param("strtol() failed to parse minor version"));
        }
        instance->minor_version= uint8_t(version);

        endptr++;
        errno= 0;
        version= strtol(endptr, &endptr, 10);
        if (errno != 0 or version == LONG_MIN or version == LONG_MAX or version > UINT8_MAX){
          instance->major_version= instance->minor_version= instance->micro_version= UINT8_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT, memcached_literal_param("strtol() failed to parse micro version"));
        }
        instance->micro_version= uint8_t(version);

        return MEMCACHED_SUCCESS;
      }
    break;

  case 'O':       // OK
    if (buffer[1] == 'K'){ return MEMCACHED_SUCCESS; }
    break;

  case 'S': // STAT
      if (buffer[1] == 'T' and buffer[2] == 'A' and buffer[3] == 'T'){
       /* STORED STATS */
        memcached_server_response_increment(instance);
        return MEMCACHED_STAT;
      }
      // SERVER_ERROR
      else if (buffer[1] == 'E' and buffer[2] == 'R' and buffer[3] == 'V' and buffer[4] == 'E' and buffer[5] == 'R' and buffer[6] == '_' and buffer[7] == 'E' and buffer[8] == 'R' and buffer[9] == 'R' and buffer[10] == 'O' and buffer[11] == 'R' ) {
        if (total_read == memcached_literal_param_size("SERVER_ERROR")){
          return MEMCACHED_SERVER_ERROR;
        }

        if (total_read >= memcached_literal_param_size("SERVER_ERROR object too large for cache") and
            (memcmp(buffer, memcached_literal_param("SERVER_ERROR object too large for cache")) == 0)){
          return MEMCACHED_E2BIG;
        }

        if (total_read >= memcached_literal_param_size("SERVER_ERROR out of memory storing object") and
            (memcmp(buffer, memcached_literal_param("SERVER_ERROR out of memory storing object")) == 0)) {
          return MEMCACHED_SERVER_MEMORY_ALLOCATION_FAILURE;
        }

        // Move past the basic error message and whitespace
        char *startptr= buffer + memcached_literal_param_size("SERVER_ERROR");
        if (startptr[0] == ' '){
          startptr++;
        }

        char *endptr= startptr;
        while (*endptr != '\r' && *endptr != '\n') endptr++;

        return memcached_set_error(*instance, MEMCACHED_SERVER_ERROR, MEMCACHED_AT, startptr, size_t(endptr - startptr));
      }
      // STORED
      else if (buffer[1] == 'T' and buffer[2] == 'O' and buffer[3] == 'R') {
      //  and buffer[4] == 'E' and buffer[5] == 'D')
        return MEMCACHED_STORED;
      }
    break;

  case 'D' : // DELETED
    if (buffer[1] == 'E' and buffer[2] == 'L' and buffer[3] == 'E' and buffer[4] == 'T' and buffer[5] == 'E' and buffer[6] == 'D'){
      return MEMCACHED_DELETED;
    }
    break;

  case 'N' : // NOT_FOUND
      if (buffer[1] == 'O' and buffer[2] == 'T'  and buffer[3] == '_'
          and buffer[4] == 'F' and buffer[5] == 'O' and buffer[6] == 'U' and buffer[7] == 'N' and buffer[8] == 'D') {
        return MEMCACHED_NOTFOUND;
      }
      // NOT_STORED
      else if (buffer[1] == 'O' and buffer[2] == 'T'  and buffer[3] == '_'
               and buffer[4] == 'S' and buffer[5] == 'T' and buffer[6] == 'O' and buffer[7] == 'R' and buffer[8] == 'E' and buffer[9] == 'D') {
        return MEMCACHED_NOTSTORED;
      }
    break;

  case 'E': { /* PROTOCOL ERROR or END */
      // END
      if (buffer[1] == 'N' and buffer[2] == 'D') {
        return MEMCACHED_END;
      }
#if 0
      // PROTOCOL_ERROR
      else if (buffer[1] == 'R' and buffer[2] == 'O' and buffer[3] == 'T' and buffer[4] == 'O' and buffer[5] == 'C' and buffer[6] == 'O' and buffer[7] == 'L'
               and buffer[8] == '_'
               and buffer[9] == 'E' and buffer[10] == 'R' and buffer[11] == 'R' and buffer[12] == 'O' and buffer[13] == 'R')
      {
        return MEMCACHED_PROTOCOL_ERROR;
      }
#endif
      // ERROR
      else if (buffer[1] == 'R' and buffer[2] == 'R' and buffer[3] == 'O' and buffer[4] == 'R')
      {
        return MEMCACHED_ERROR;
      }
      // EXISTS
      else if (buffer[1] == 'X' and buffer[2] == 'I' and buffer[3] == 'S' and buffer[4] == 'T' and buffer[5] == 'S')
      {
        return MEMCACHED_DATA_EXISTS;
      }
    }
    break;

  case 'T': /* TOUCHED */
    {
      // TOUCHED
      if (buffer[1] == 'O' and buffer[2] == 'U' and buffer[3] == 'C' and buffer[4] == 'H' and buffer[5] == 'E' and buffer[6] == 'D')
      {
        return MEMCACHED_SUCCESS;
      }
    }
    break;

  case 'I': /* ITEM */
    {
      // ITEM
      if (buffer[1] == 'T' and buffer[2] == 'E' and buffer[3] == 'M')
      {
        /* We add back in one because we will need to search for END */
        memcached_server_response_increment(instance);
        return MEMCACHED_ITEM;
      }
    }
    break;

  case 'C': /* CLIENT ERROR */
    {
      // CLIENT_ERROR
      if (buffer[1] == 'L' and buffer[2] == 'I' and buffer[3] == 'E' and buffer[4] == 'N' and buffer[5] == 'T'
          and buffer[6] == '_'
          and buffer[7] == 'E' and buffer[8] == 'R' and buffer[9] == 'R' and buffer[10] == 'O' and buffer[11] == 'R')
      {
        // Move past the basic error message and whitespace
        char *startptr= buffer + memcached_literal_param_size("CLIENT_ERROR");
        if (startptr[0] == ' ')
        {
          startptr++;
        }

        char *endptr= startptr;
        while (*endptr != '\r' && *endptr != '\n') endptr++;

        return memcached_set_error(*instance, MEMCACHED_CLIENT_ERROR, MEMCACHED_AT, startptr, size_t(endptr - startptr));
      }
    }
    break;

  case '0': /* INCR/DECR response */
  case '1': /* INCR/DECR response */
  case '2': /* INCR/DECR response */
  case '3': /* INCR/DECR response */
  case '4': /* INCR/DECR response */
  case '5': /* INCR/DECR response */
  case '6': /* INCR/DECR response */
  case '7': /* INCR/DECR response */
  case '8': /* INCR/DECR response */
  case '9': /* INCR/DECR response */
    {
      errno= 0;
      unsigned long long int auto_return_value= strtoull(buffer, (char **)NULL, 10);

      if (auto_return_value == ULLONG_MAX and errno == ERANGE)
      {
        result->numeric_value= UINT64_MAX;
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT,
                                   memcached_literal_param("Numeric response was out of range"));
      }
      else if (errno == EINVAL)
      {
        result->numeric_value= UINT64_MAX;
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT,
                                   memcached_literal_param("Numeric response was out of range"));
      }
      else if (errno != 0)
      {
        result->numeric_value= UINT64_MAX;
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT,
                                   memcached_literal_param("Numeric response was out of range"));
      }

      result->numeric_value= uint64_t(auto_return_value);

      WATCHPOINT_STRING(buffer);
      return MEMCACHED_SUCCESS;
    }

  default:
    break;
  }

  buffer[total_read]= 0;
#if 0
  if (total_read >= sizeof("STORSTORED") -1)
  {
    fprintf(stderr, "%s:%d '%s', %.*s\n", __FILE__, __LINE__,
            buffer, MEMCACHED_MAX_BUFFER, instance->read_buffer);
    assert(memcmp(buffer,"STORSTORED", sizeof("STORSTORED") -1));
  }
#endif
  return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT,
                             buffer, total_read);
}

static memcached_return_t binary_read_one_response(memcached_instance_st* instance,
                                                   char *buffer, const size_t buffer_length,
                                                   memcached_result_st *result)
{
  memcached_return_t rc;
  protocol_binary_response_header header;

  assert(memcached_is_binary(instance->root));

  if ((rc= memcached_safe_read(instance, &header.bytes, sizeof(header.bytes))) != MEMCACHED_SUCCESS)
  {
    WATCHPOINT_ERROR(rc);
    return rc;
  }

  if (header.response.magic != PROTOCOL_BINARY_RES)
  {
    return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
  }

  /*
   ** Convert the header to host local endian!
 */
  header.response.keylen= ntohs(header.response.keylen);
  header.response.status= ntohs(header.response.status);
  header.response.bodylen= ntohl(header.response.bodylen);
  header.response.cas= memcached_ntohll(header.response.cas);
  uint32_t bodylen= header.response.bodylen;

  if (header.response.status == PROTOCOL_BINARY_RESPONSE_SUCCESS or
      header.response.status == PROTOCOL_BINARY_RESPONSE_AUTH_CONTINUE)
  {
    switch (header.response.opcode)
    {
    case PROTOCOL_BINARY_CMD_GETKQ:
      /*
       * We didn't increment the response counter for the GETKQ packet
       * (only the final NOOP), so we need to increment the counter again.
       */
      memcached_server_response_increment(instance);
      /* FALLTHROUGH */
    case PROTOCOL_BINARY_CMD_GETK:
      {
        uint16_t keylen= header.response.keylen;
        memcached_result_reset(result);
        result->item_cas= header.response.cas;

        if ((rc= memcached_safe_read(instance, &result->item_flags, sizeof (result->item_flags))) != MEMCACHED_SUCCESS)
        {
          WATCHPOINT_ERROR(rc);
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }

        result->item_flags= ntohl(result->item_flags);
        bodylen -= header.response.extlen;

        result->key_length= keylen;
        if (memcached_failed(rc= memcached_safe_read(instance, result->item_key, keylen)))
        {
          WATCHPOINT_ERROR(rc);
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }

        // Only bother with doing this if key_length > 0
        if (result->key_length)
        {
          if (memcached_array_size(instance->root->_namespace) and memcached_array_size(instance->root->_namespace) >= result->key_length)
          {
            return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
          }

          if (memcached_array_size(instance->root->_namespace))
          {
            result->key_length-= memcached_array_size(instance->root->_namespace);
            memmove(result->item_key, result->item_key +memcached_array_size(instance->root->_namespace), result->key_length);
          }
        }

        bodylen -= keylen;
        if (memcached_failed(memcached_string_check(&result->value, bodylen)))
        {
          return MEMCACHED_MEMORY_ALLOCATION_FAILURE;
        }

        char *vptr= memcached_string_value_mutable(&result->value);
        if (memcached_failed(rc= memcached_safe_read(instance, vptr, bodylen)))
        {
          WATCHPOINT_ERROR(rc);
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }

        memcached_string_set_length(&result->value, bodylen);
      }
      break;

    case PROTOCOL_BINARY_CMD_INCREMENT:
    case PROTOCOL_BINARY_CMD_DECREMENT:
      {
        if (bodylen != sizeof(uint64_t))
        {
          result->numeric_value= UINT64_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
        }

        uint64_t val;
        if ((rc= memcached_safe_read(instance, &val, sizeof(val))) != MEMCACHED_SUCCESS)
        {
          result->numeric_value= UINT64_MAX;
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }

        result->numeric_value= memcached_ntohll(val);
      }
      break;

    case PROTOCOL_BINARY_CMD_SASL_LIST_MECHS:
      {
        if (header.response.keylen != 0 || bodylen + 1 > buffer_length)
        {
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }
        else
        {
          if ((rc= memcached_safe_read(instance, buffer, bodylen)) != MEMCACHED_SUCCESS)
          {
            return MEMCACHED_UNKNOWN_READ_FAILURE;
          }
        }
      }
      break;

    case PROTOCOL_BINARY_CMD_VERSION:
      {
        char version_buffer[32]; // @todo document this number
        memset(version_buffer, 0, sizeof(version_buffer));

        if (memcached_safe_read(instance, version_buffer, bodylen) != MEMCACHED_SUCCESS)
        {
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }

        char *endptr;
        errno= 0;
        long int version= strtol(version_buffer, &endptr, 10);
        if (errno != 0 or version == LONG_MIN or version == LONG_MAX or version > UINT8_MAX or version == 0)
        {
          instance->major_version= instance->minor_version= instance->micro_version= UINT8_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT, memcached_literal_param("strtol() failed to parse major version"));
        }
        instance->major_version= uint8_t(version);

        endptr++;
        errno= 0;
        version= strtol(endptr, &endptr, 10);
        if (errno != 0 or version == LONG_MIN or version == LONG_MAX or version > UINT8_MAX)
        {
          instance->major_version= instance->minor_version= instance->micro_version= UINT8_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT, memcached_literal_param("strtol() failed to parse minor version"));
        }
        instance->minor_version= uint8_t(version);

        endptr++;
        errno= 0;
        version= strtol(endptr, &endptr, 10);
        if (errno != 0 or version == LONG_MIN or version == LONG_MAX or version > UINT8_MAX)
        {
          instance->major_version= instance->minor_version= instance->micro_version= UINT8_MAX;
          return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT, memcached_literal_param("strtol() failed to parse micro version"));
        }
        instance->micro_version= uint8_t(version);
      }
      break;

    case PROTOCOL_BINARY_CMD_TOUCH:
      {
        rc= MEMCACHED_SUCCESS;
        if (bodylen == 4) // The four byte read is a bug?
        {
          char touch_buffer[4]; // @todo document this number
          rc= memcached_safe_read(instance, touch_buffer, sizeof(touch_buffer));
#if 0
          fprintf(stderr, "%s:%d %d %d %d %d %.*s(%d)\n", __FILE__, __LINE__,
                  int(touch_buffer[0]),
                  int(touch_buffer[1]),
                  int(touch_buffer[2]),
                  int(touch_buffer[3]),
                  int(bodylen), touch_buffer, int(bodylen));
#endif
        }
        return memcached_set_error(*instance, rc, MEMCACHED_AT);
      }

    case PROTOCOL_BINARY_CMD_FLUSH:
    case PROTOCOL_BINARY_CMD_QUIT:
    case PROTOCOL_BINARY_CMD_SET:
    case PROTOCOL_BINARY_CMD_ADD:
    case PROTOCOL_BINARY_CMD_REPLACE:
    case PROTOCOL_BINARY_CMD_APPEND:
    case PROTOCOL_BINARY_CMD_PREPEND:
    case PROTOCOL_BINARY_CMD_DELETE:
      {
        WATCHPOINT_ASSERT(bodylen == 0);
        return MEMCACHED_SUCCESS;
      }

    case PROTOCOL_BINARY_CMD_NOOP:
      {
        WATCHPOINT_ASSERT(bodylen == 0);
        return MEMCACHED_END;
      }

    case PROTOCOL_BINARY_CMD_STAT:
      {
        if (bodylen == 0)
        {
          return MEMCACHED_END;
        }
        else if (bodylen + 1 > buffer_length)
        {
          /* not enough space in buffer.. should not happen... */
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }
        else
        {
          size_t keylen= header.response.keylen;
          memset(buffer, 0, buffer_length);
          if ((rc= memcached_safe_read(instance, buffer, keylen)) != MEMCACHED_SUCCESS ||
              (rc= memcached_safe_read(instance, buffer + keylen + 1, bodylen - keylen)) != MEMCACHED_SUCCESS)
          {
            WATCHPOINT_ERROR(rc);
            return MEMCACHED_UNKNOWN_READ_FAILURE;
          }
        }
      }
      break;

    case PROTOCOL_BINARY_CMD_SASL_AUTH:
    case PROTOCOL_BINARY_CMD_SASL_STEP:
      {
        memcached_result_reset(result);
        result->item_cas= header.response.cas;

        if (memcached_string_check(&result->value,
                                   bodylen) != MEMCACHED_SUCCESS)
          return MEMCACHED_MEMORY_ALLOCATION_FAILURE;

        char *vptr= memcached_string_value_mutable(&result->value);
        if ((rc= memcached_safe_read(instance, vptr, bodylen)) != MEMCACHED_SUCCESS)
        {
          WATCHPOINT_ERROR(rc);
          return MEMCACHED_UNKNOWN_READ_FAILURE;
        }

        memcached_string_set_length(&result->value, bodylen);
      }
      break;
    default:
      {
        /* Command not implemented yet! */
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
      }
    }
  }
  else if (header.response.bodylen)
  {
    /* What should I do with the error message??? just discard it for now */
    char hole[SMALL_STRING_LEN];
    while (bodylen > 0)
    {
      size_t nr= (bodylen > SMALL_STRING_LEN) ? SMALL_STRING_LEN : bodylen;
      if ((rc= memcached_safe_read(instance, hole, nr)) != MEMCACHED_SUCCESS)
      {
        WATCHPOINT_ERROR(rc);
        return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
      }
      bodylen-= (uint32_t) nr;
    }

    /* This might be an error from one of the quiet commands.. if
     * so, just throw it away and get the next one. What about creating
     * a callback to the user with the error information?
   */
    switch (header.response.opcode)
    {
    case PROTOCOL_BINARY_CMD_SETQ:
    case PROTOCOL_BINARY_CMD_ADDQ:
    case PROTOCOL_BINARY_CMD_REPLACEQ:
    case PROTOCOL_BINARY_CMD_APPENDQ:
    case PROTOCOL_BINARY_CMD_PREPENDQ:
      return binary_read_one_response(instance, buffer, buffer_length, result);

    default:
      break;
    }
  }

  rc= MEMCACHED_SUCCESS;
  if (header.response.status != 0)
  {
    switch (header.response.status)
    {
    case PROTOCOL_BINARY_RESPONSE_KEY_ENOENT:
      rc= MEMCACHED_NOTFOUND;
      break;

    case PROTOCOL_BINARY_RESPONSE_KEY_EEXISTS:
      rc= MEMCACHED_DATA_EXISTS;
      break;

    case PROTOCOL_BINARY_RESPONSE_NOT_STORED:
      rc= MEMCACHED_NOTSTORED;
      break;

    case PROTOCOL_BINARY_RESPONSE_E2BIG:
      rc= MEMCACHED_E2BIG;
      break;

    case PROTOCOL_BINARY_RESPONSE_ENOMEM:
      rc= MEMCACHED_MEMORY_ALLOCATION_FAILURE;
      break;

    case PROTOCOL_BINARY_RESPONSE_AUTH_CONTINUE:
      rc= MEMCACHED_AUTH_CONTINUE;
      break;

    case PROTOCOL_BINARY_RESPONSE_AUTH_ERROR:
      rc= MEMCACHED_AUTH_FAILURE;
      break;

    case PROTOCOL_BINARY_RESPONSE_EINVAL:
    case PROTOCOL_BINARY_RESPONSE_UNKNOWN_COMMAND:
    default:
      return memcached_set_error(*instance, MEMCACHED_UNKNOWN_READ_FAILURE, MEMCACHED_AT);
      break;
    }
  }

  return rc;
}

static memcached_return_t _read_one_response(memcached_instance_st* instance,
                                             char *buffer, const size_t buffer_length,
                                             memcached_result_st *result)
{
#if ENABLE_PRINT
   printf("libmemcached/response.cc - _read_one_response()\n");
#endif
  memcached_server_response_decrement(instance);

  if (result == NULL)
  {
    Memcached *root= (Memcached *)instance->root;
    result = &root->result;
  }

  memcached_return_t rc;
  if (memcached_is_binary(instance->root))
  {
    //printf("libmemcached/response.cc - binary_read_one_response() call \n");
    rc= binary_read_one_response(instance, buffer, buffer_length, result);
  }
  else
  {
#if ENABLE_PRINT
     printf("libmemcached/response.cc - textual_read_one_response() call\n"); //buffer 안에는 쓰레기값 아니면 END만 들어있슴..
     //printf("\t textual_read_one_response() buffer : %s\n", buffer);
#endif
    rc= textual_read_one_response(instance, buffer, buffer_length, result);
  }

  if (memcached_fatal(rc))
  {
    //printf("libmemcached/response.cc - memcached_io_reset() call\n");
    memcached_io_reset(instance);
  }
#if ENABLE_PRINT
   printf("libmemcached/response.cc - _read_one_response end\n");
#endif
  return rc;
}

memcached_return_t memcached_read_one_response(memcached_instance_st* instance,
                                               memcached_result_st *result)
{
  char buffer[SMALL_STRING_LEN];

  if (memcached_is_udp(instance->root))
  {
    return memcached_set_error(*instance, MEMCACHED_NOT_SUPPORTED, MEMCACHED_AT);
  }


  return _read_one_response(instance, buffer, sizeof(buffer), result);
}

//여기 안들어감
memcached_return_t memcached_response(memcached_instance_st* instance,
                                      memcached_result_st *result) 
{
  char buffer[1024];
  //printf("libmemcached/response.cc - memcached_response()\n");
  return memcached_response(instance, buffer, sizeof(buffer), result);
}

memcached_return_t memcached_response(memcached_instance_st* instance,
                                      char *buffer, size_t buffer_length,
                                      memcached_result_st *result)
{
  //printf("libmemcached/response.cc :: [DEBUG] memcached_response()\n");
#if ENABLE_PRINT
  printf("libmemcached/response.cc - memcached_response()2\n");
#endif
  if (memcached_is_udp(instance->root))
  {
    return memcached_set_error(*instance, MEMCACHED_NOT_SUPPORTED, MEMCACHED_AT);
  }

  /* We may have old commands in the buffer not sent, first purge */
  if ((instance->root->flags.no_block) and (memcached_is_processing_input(instance->root) == false))
  {
#if ENABLE_PRINT
    printf("libmemcached/response.cc - memcached_response()2 memcached_io_write call\n");
#endif
    (void)memcached_io_write(instance);
  }

  /*  Before going into loop wait to see if we have any IO waiting for us */
  if (0){
#if ENABLE_PRINT
    printf("libmemcached/response.cc - memcached_response()2 memcached_io_wait_for_read call\n");
#endif
    memcached_return_t read_rc= memcached_io_wait_for_read(instance);
    fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, memcached_strerror(NULL, read_rc));
  }

  /*
   * The previous implementation purged all pending requests and just
   * returned the last one. Purge all pending messages to ensure backwards
   * compatibility.
 */
  if (memcached_is_binary(instance->root) == false and memcached_server_response_count(instance) > 1){
#if ENABLE_PRINT
    printf("libmemcached/response.cc - memcached_response()2 last if statement\n");
#endif
    memcached_result_st junked_result;

    memcached_result_st *junked_result_ptr= memcached_result_create(instance->root, &junked_result);

    assert(junked_result_ptr);

    while (memcached_server_response_count(instance) > 1)
    {
      memcached_return_t rc= _read_one_response(instance, buffer, buffer_length, junked_result_ptr);

      // @TODO should we return an error on another but a bad read case?
      if (memcached_fatal(rc))
      {
        memcached_result_free(junked_result_ptr);
        return rc;
      }
    }
    memcached_result_free(junked_result_ptr);
  }
#if ENABLE_PRINT
  printf("libmemcached/response.cc - memcached_response()2 _read_one_response call\n");
  printf("\t memcached_response()2 buffer : %s\n", buffer);
#endif
  return _read_one_response(instance, buffer, buffer_length, result); //바로 여기로 들어감
}
