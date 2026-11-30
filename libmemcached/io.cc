/*  vim:expandtab:shiftwidth=2:tabstop=2:smarttab:
 * 
 *  LibMemcached
 *
 *  Copyright (C) 2011 Data Differential, http://datadifferential.com/
 *  Copyright (C) 2006-2009 Brian Aker
 *  All rights reserved.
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
#include <string.h>
#include <mpi.h>
#include <time.h>
#include <stdlib.h>

MPI_Request request;
MPI_Status mpi_recv_status;
struct timespec start, end;
#define BILLION 1000000000UL

#ifdef HAVE_SYS_SOCKET_H
# include <sys/socket.h>

#endif

static unsigned long all_resp_time= 0;
static unsigned long all_resp_count= 0;
static bool measure_time_active= false;
static struct timespec wait_start;
static int expected_response_rank= -1;

enum { GET_SEND, GET_PROBE, GET_BATCH, GET_INVALIDATE, GET_RECV, GET_PHASES };
static struct timespec get_phase_start;
static unsigned long long get_phase_ns[GET_PHASES];
static unsigned long long get_phase_calls[GET_PHASES];
static unsigned long long get_phase_totals[3][GET_PHASES];
static unsigned long long get_phase_call_totals[3][GET_PHASES];
static unsigned long long get_phase_requests[3];
static unsigned long long get_phase_other_ns[3];

extern "C" void measure_get_phase_begin(int phase) {
  if (measure_time_active && phase >= 0 && phase < GET_PHASES)
    clock_gettime(CLOCK_MONOTONIC, &get_phase_start);
}

extern "C" void measure_get_phase_end(int phase) {
  if (!measure_time_active || phase < 0 || phase >= GET_PHASES) return;
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  get_phase_ns[phase] += (unsigned long long)(now.tv_sec - get_phase_start.tv_sec)
      * 1000000000ULL + now.tv_nsec - get_phase_start.tv_nsec;
  get_phase_calls[phase]++;
}

typedef enum latency_source_t {
  LATENCY_SOURCE_DPU,
  LATENCY_SOURCE_SERVER,
  LATENCY_SOURCE_MISS_FORWARDING
} latency_source_t;
typedef struct latency_sample_st {
  unsigned long latency;
  latency_source_t source;
} latency_sample_st;

//latency들 저장하는 배열들. DPU/Server/Missforwarding에 맞춰 저장
static latency_sample_st *dpu_latency_list= NULL;
static latency_sample_st *server_latency_list= NULL;
static latency_sample_st *miss_forwarding_latency_list= NULL;

//위 배열을 관리하기 위한 각종 변수들
static unsigned long dpu_latency_capacity= 0;
static unsigned long dpu_resp_time= 0;
static unsigned long dpu_resp_count= 0;

static unsigned long server_latency_capacity= 0;
static unsigned long server_resp_time= 0;
static unsigned long server_resp_count= 0;

static unsigned long miss_forwarding_latency_capacity= 0;
static unsigned long miss_forwarding_resp_time= 0;
static unsigned long miss_forwarding_resp_count= 0;

static inline unsigned long client_elapsed_ns(const struct timespec *start_time, const struct timespec *end_time){
  return (unsigned long)((end_time->tv_sec - start_time->tv_sec) * BILLION + (end_time->tv_nsec - start_time->tv_nsec));
}

static int compare_latency(const void *a, const void *b) {
  unsigned long left= ((const latency_sample_st *)a)->latency;
  unsigned long right= ((const latency_sample_st *)b)->latency;

  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

//측정한 GET 요청 1개의 latency를 배열에 저장
static void save_latency(latency_sample_st **latency_list, unsigned long *latency_capacity, unsigned long latency_count, unsigned long elapsed_ns, latency_source_t source) {
  //데이터의 개수를 libmemcached는 몰라서, 그냥 공간 부족해지면 배열 크기를 2배로 확장하는 방법 사용
  if (latency_count >= *latency_capacity) {
    unsigned long new_capacity;
    if (*latency_capacity != 0) {
      new_capacity= *latency_capacity * 2;
    } else {
      new_capacity= 1024;
    }
    latency_sample_st *new_list= (latency_sample_st *)realloc(*latency_list,  new_capacity * sizeof(latency_sample_st));
    if (new_list == NULL) {
      return;
    }
    *latency_list= new_list;
    *latency_capacity= new_capacity;
  }

  (*latency_list)[latency_count].latency= elapsed_ns;
  (*latency_list)[latency_count].source= source;
}

static const char *latency_source_name(latency_source_t source) {
  if (source == LATENCY_SOURCE_DPU) return "dpu";
  if (source == LATENCY_SOURCE_SERVER) return "server";
  if (source == LATENCY_SOURCE_MISS_FORWARDING) return "miss_forwarding";
  return "unknown";
}

// DPU/Server/Miss forwarding 모두 합치고 전체 요청 중 P99는 어디서 발생했는지 출력
static void print_overall_p99_source(void) {

  unsigned long total_count= dpu_resp_count + server_resp_count + miss_forwarding_resp_count;
  if (total_count == 0) {
    return;
  }

  //latency들 다 모을 배열 생성
  latency_sample_st *all_latencies= (latency_sample_st *)malloc(total_count * sizeof(latency_sample_st));
  if (all_latencies == NULL) {
    return;
  }

  unsigned long offset= 0;
  if (dpu_resp_count > 0) {
    memcpy(all_latencies + offset, dpu_latency_list, dpu_resp_count * sizeof(latency_sample_st));
  }
  offset+= dpu_resp_count;
  if (server_resp_count > 0) {
    memcpy(all_latencies + offset, server_latency_list, server_resp_count * sizeof(latency_sample_st));
  }
  offset+= server_resp_count;
  if (miss_forwarding_resp_count > 0) {
    memcpy(all_latencies + offset, miss_forwarding_latency_list, miss_forwarding_resp_count * sizeof(latency_sample_st));
  }

  //정렬
  qsort(all_latencies, total_count, sizeof(latency_sample_st), compare_latency);
  unsigned long p99_index= ((total_count - 1) * 99) / 100;
  latency_sample_st *p99_sample= &all_latencies[p99_index];
  printf("[client] overall_p99 latency=%lu source=%s\n", p99_sample->latency, latency_source_name(p99_sample->source));

  free(all_latencies);
}

static void print_latency_summary(const char *name, const latency_sample_st *latency_list,  unsigned long latency_count, unsigned long total_time) {
  latency_sample_st *sorted_latency= NULL;
  unsigned long avg_latency= latency_count ? total_time / latency_count : 0;
  unsigned long p50_latency= 0;
  unsigned long p99_latency= 0;
  unsigned long p99_index= 0;

  if (latency_count > 0) {
    sorted_latency= (latency_sample_st *)malloc(latency_count * sizeof(latency_sample_st));
    if (sorted_latency == NULL) {
      printf("[client] %s malloc_failed count=%lu\n", name, latency_count);
      return;
    }

    memcpy(sorted_latency, latency_list, latency_count * sizeof(latency_sample_st));
    qsort(sorted_latency, latency_count, sizeof(latency_sample_st), compare_latency);
    p99_index= ((latency_count - 1) * 99) / 100;
    p50_latency= sorted_latency[latency_count / 2].latency;
    p99_latency= sorted_latency[p99_index].latency;
  }

  printf("[client result] %s count=%lu avg=%lu p50=%lu p99=%lu\n", name, latency_count, avg_latency, p50_latency, p99_latency);

  free(sorted_latency);
}

extern "C" __attribute__((visibility("default"))) void measure_latency_reset(void) {
  memset(get_phase_totals, 0, sizeof(get_phase_totals));
  memset(get_phase_call_totals, 0, sizeof(get_phase_call_totals));
  memset(get_phase_requests, 0, sizeof(get_phase_requests));
  memset(get_phase_other_ns, 0, sizeof(get_phase_other_ns));
  all_resp_time= 0;
  all_resp_count= 0;
  dpu_resp_time= 0;
  dpu_resp_count= 0;
  server_resp_time= 0;
  server_resp_count= 0;
  measure_time_active= false;
  free(dpu_latency_list);
  dpu_latency_list= NULL;
  dpu_latency_capacity= 0;
  free(server_latency_list);
  server_latency_list= NULL;
  server_latency_capacity= 0;
  miss_forwarding_resp_time= 0;
  miss_forwarding_resp_count= 0;
  free(miss_forwarding_latency_list);
  miss_forwarding_latency_list= NULL;
  miss_forwarding_latency_capacity= 0;
  expected_response_rank= -1;
}

//client가 GET 요청 보내는 rank DPU인지 server인지 기록
extern "C" __attribute__((visibility("default"))) void get_wait_set_expected_rank(int rank) {
  expected_response_rank= rank;
}

//시간 기록 시작
extern "C" void measure_latency_start(void) {
  memset(get_phase_ns, 0, sizeof(get_phase_ns));
  memset(get_phase_calls, 0, sizeof(get_phase_calls));
  clock_gettime(CLOCK_MONOTONIC, &wait_start);
  measure_time_active= true;
}

extern "C" void measure_latency_end(int rank) {
  struct timespec wait_end;
  unsigned long elapsed_ns = 0;

  if (measure_time_active == false) return;

  clock_gettime(CLOCK_MONOTONIC, &wait_end); 
  elapsed_ns= client_elapsed_ns(&wait_start, &wait_end);
  all_resp_time+= elapsed_ns; //총 기다린 모든 시간
  all_resp_count++;
  int route = -1;
  if (expected_response_rank == 0 && rank == 0) route = 0;
  else if (expected_response_rank == 1 && rank == 1) route = 1;
  else if (expected_response_rank == 0 && rank == 1) route = 2;
  if (route >= 0) {
    unsigned long long measured_ns = 0;
    get_phase_requests[route]++;
    for (int phase = 0; phase < GET_PHASES; phase++) {
      get_phase_totals[route][phase] += get_phase_ns[phase];
      get_phase_call_totals[route][phase] += get_phase_calls[phase];
      measured_ns += get_phase_ns[phase];
    }
    if (elapsed_ns >= measured_ns)
      get_phase_other_ns[route] += elapsed_ns - measured_ns;
  }
  //DPU에 보내고, DPU가 잘 응답한 경우
  if (expected_response_rank == 0 && rank == 0) {
    save_latency(&dpu_latency_list, &dpu_latency_capacity, dpu_resp_count, elapsed_ns, LATENCY_SOURCE_DPU);
    dpu_resp_time += elapsed_ns;
    dpu_resp_count++;
  } else if (expected_response_rank == 1 && rank == 1) {
    //서버에 보내고, 서버가 잘 응답한 경우
    save_latency(&server_latency_list, &server_latency_capacity, server_resp_count, elapsed_ns, LATENCY_SOURCE_SERVER);
    server_resp_time += elapsed_ns;
    server_resp_count++;
  } else if (expected_response_rank == 0 && rank == 1) {
    //miss forwarding 된 경우
    save_latency(&miss_forwarding_latency_list, &miss_forwarding_latency_capacity, miss_forwarding_resp_count, elapsed_ns, LATENCY_SOURCE_MISS_FORWARDING);
    miss_forwarding_resp_time += elapsed_ns;
    miss_forwarding_resp_count++;
  }
  measure_time_active= false;
  expected_response_rank= -1;
}

extern "C" __attribute__((visibility("default"))) void measure_latency_print(void){
  int rank= -1;
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);

  printf("[client_get_wait_response] count=%lu total_time=%lu avg_time=%lu\n", all_resp_count, all_resp_time, all_resp_count ? all_resp_time / all_resp_count : 0);
  printf("[CLIENT GET ROUTES] rank=%d dpu_requests=%lu dpu_hit=%lu forwarding=%lu direct_server=%lu\n",
         rank, dpu_resp_count + miss_forwarding_resp_count, dpu_resp_count,
         miss_forwarding_resp_count, server_resp_count);
  const char *routes[] = {"dpu_hit", "server", "forwarding"};
  const char *phases[] = {"send", "probe", "batch", "invalidate", "recv"};
  for (int route = 0; route < 3; route++) {
    printf("[CLIENT GET PHASES] rank=%d route=%s count=%llu", rank,
           routes[route], get_phase_requests[route]);
    for (int phase = 0; phase < GET_PHASES; phase++) {
      printf(" %s_ns=%llu %s_calls=%llu %s_avg_per_get_ns=%.2f",
             phases[phase], get_phase_totals[route][phase],
             phases[phase], get_phase_call_totals[route][phase], phases[phase],
             get_phase_requests[route] ? (double)get_phase_totals[route][phase]
                 / get_phase_requests[route] : 0.0);
    }
    printf(" other_ns=%llu\n", get_phase_other_ns[route]);
  }
  print_latency_summary("dpu_latency", dpu_latency_list, dpu_resp_count, dpu_resp_time);
  print_latency_summary("server_latency", server_latency_list, server_resp_count, server_resp_time);
  print_latency_summary("miss_forwarding_latency", miss_forwarding_latency_list, miss_forwarding_resp_count, miss_forwarding_resp_time);
  print_overall_p99_source();
  // print_latency_summary("mismatch_latency", mismatch_latency_list, mismatch_resp_count, mismatch_resp_time);
  fflush(stdout);
}

void initialize_binary_request(memcached_instance_st* server, protocol_binary_request_header& header){
  server->request_id++;
  header.request.magic= PROTOCOL_BINARY_REQ;
  header.request.opaque= htons(server->request_id);
}

enum memc_read_or_write {
  MEM_READ,
  MEM_WRITE
};

/**
 * Try to fill the input buffer for a server with as much
 * data as possible.
 *
 * @param instance the server to pack
 */
static bool repack_input_buffer(memcached_instance_st* instance)
{
  if (instance->read_ptr != instance->read_buffer)
  {
    /* Move all of the data to the beginning of the buffer so
     ** that we can fit more data into the buffer...
   */
    //printf("client repack_input_buffer, instance->read_buffer_length : %d | instance->read_buffer : %s\n", instance->read_buffer_length, instance->read_buffer);
    memmove(instance->read_buffer, instance->read_ptr, instance->read_buffer_length);
    instance->read_ptr= instance->read_buffer;
    instance->read_data_length= instance->read_buffer_length;
  }

  /* There is room in the buffer, try to fill it! */
  if (instance->read_buffer_length != MEMCACHED_MAX_BUFFER)
  {
    do {
      /* Just try a single read to grab what's available */
      ssize_t nr;
      if ((nr= ::recv(instance->fd,
                      instance->read_ptr + instance->read_data_length,
                      MEMCACHED_MAX_BUFFER - instance->read_data_length,
                      MSG_NOSIGNAL)) <= 0)
      {
        if (nr == 0)
        {
          memcached_set_error(*instance, MEMCACHED_CONNECTION_FAILURE, MEMCACHED_AT);
        }
        else
        {
          switch (get_socket_errno())
          {
          case EINTR:
            continue;

#if EWOULDBLOCK != EAGAIN
          case EWOULDBLOCK:
#endif
          case EAGAIN:
#ifdef __linux
          case ERESTART:
#endif
            break; // No IO is fine, we can just move on

          default:
            memcached_set_errno(*instance, get_socket_errno(), MEMCACHED_AT);
          }
        }

        break;
      }
      else // We read data, append to our read buffer
      {
        instance->read_data_length+= size_t(nr);
        instance->read_buffer_length+= size_t(nr);

        return true;
      }
    } while (false);
  }

  return false;
}

/**
 * If the we have callbacks connected to this server structure
 * we may start process the input queue and fire the callbacks
 * for the incomming messages. This function is _only_ called
 * when the input buffer is full, so that we _know_ that we have
 * at least _one_ message to process.
 *
 * @param instance the server to star processing iput messages for
 * @return true if we processed anything, false otherwise
 */
static bool process_input_buffer(memcached_instance_st* instance)
{
  /*
   ** We might be able to process some of the response messages if we
   ** have a callback set up
 */
  if (instance->root->callbacks != NULL)
  {
    /*
     * We might have responses... try to read them out and fire
     * callbacks
   */
    memcached_callback_st cb= *instance->root->callbacks;

    memcached_set_processing_input((Memcached *)instance->root, true);

    char buffer[MEMCACHED_DEFAULT_COMMAND_SIZE];
    Memcached *root= (Memcached *)instance->root;
    memcached_return_t error= memcached_response(instance, buffer, sizeof(buffer), &root->result);

    memcached_set_processing_input(root, false);

    if (error == MEMCACHED_SUCCESS)
    {
      for (unsigned int x= 0; x < cb.number_of_callback; x++)
      {
        error= (*cb.callback[x])(instance->root, &root->result, cb.context);
        if (error != MEMCACHED_SUCCESS)
        {
          break;
        }
      }

      /* @todo what should I do with the error message??? */
    }
    /* @todo what should I do with other error messages?? */
    return true;
  }

  return false;
}

static memcached_return_t io_wait(memcached_instance_st* instance,
                                  const short events)
{
#if ENABLE_PRINT
  printf("libmemcached/io.cc - io_wait()\n");
#endif
  /*
   ** We are going to block on write, but at least on Solaris we might block
   ** on write if we haven't read anything from our input buffer..
   ** Try to purge the input buffer if we don't do any flow control in the
   ** application layer (just sending a lot of data etc)
   ** The test is moved down in the purge function to avoid duplication of
   ** the test.
 */
  if (events & POLLOUT)
  {
    if (memcached_purge(instance) == false)
    {
      return MEMCACHED_FAILURE;
    }
  }

  struct pollfd fds;
  fds.fd= instance->fd;
  fds.events= events;
  fds.revents= 0;

  if (fds.events & POLLOUT) /* write */
  {
    instance->io_wait_count.write++;
  }
  else
  {
    instance->io_wait_count.read++;
  }

  if (instance->root->poll_timeout == 0) // Mimic 0 causes timeout behavior (not all platforms do this)
  {
    return memcached_set_error(*instance, MEMCACHED_TIMEOUT, MEMCACHED_AT, memcached_literal_param("poll_timeout() was set to zero"));
  }

  size_t loop_max= 5;
  while (--loop_max) // While loop is for ERESTART or EINTR
  {
    int active_fd= poll(&fds, 1, instance->root->poll_timeout);

    if (active_fd >= 1)
    {
      assert_msg(active_fd == 1 , "poll() returned an unexpected number of active file descriptors");
      if (fds.revents & POLLIN or fds.revents & POLLOUT)
      {
        return MEMCACHED_SUCCESS;
      }

      if (fds.revents & POLLHUP)
      {
        return memcached_set_error(*instance, MEMCACHED_CONNECTION_FAILURE, MEMCACHED_AT, 
                                   memcached_literal_param("poll() detected hang up"));
      }

      if (fds.revents & POLLERR)
      {
        int local_errno= EINVAL;
        int err;
        socklen_t len= sizeof (err);
#if ENABLE_PRINT
        printf("libmemcached/io.cc - io_wait() getsockopt call\n");
#endif
        if (getsockopt(instance->fd, SOL_SOCKET, SO_ERROR, (char*)&err, &len) == 0)
        {
          if (err == 0) // treat this as EINTR
          {
            continue;
          }
          local_errno= err;
        }
#if ENABLE_PRINT
        printf("libmemcached/io.cc - io_wait() memcached_quit_server call\n");
#endif
        memcached_quit_server(instance, true);
        return memcached_set_errno(*instance, local_errno, MEMCACHED_AT,
                                   memcached_literal_param("poll() returned POLLHUP"));
      }
      
      return memcached_set_error(*instance, MEMCACHED_FAILURE, MEMCACHED_AT, memcached_literal_param("poll() returned a value that was not dealt with"));
    }

    if (active_fd == 0)
    {
      return memcached_set_error(*instance, MEMCACHED_TIMEOUT, MEMCACHED_AT, memcached_literal_param("No active_fd were found"));
    }

    // Only an error should result in this code being called.
    int local_errno= get_socket_errno(); // We cache in case memcached_quit_server() modifies errno
    assert_msg(active_fd == -1 , "poll() returned an unexpected value");
    switch (local_errno)
    {
#ifdef __linux
    case ERESTART:
#endif
    case EINTR:
      continue;

    case EFAULT:
    case ENOMEM:
      memcached_set_error(*instance, MEMCACHED_MEMORY_ALLOCATION_FAILURE, MEMCACHED_AT);

    case EINVAL:
      memcached_set_error(*instance, MEMCACHED_MEMORY_ALLOCATION_FAILURE, MEMCACHED_AT, memcached_literal_param("RLIMIT_NOFILE exceeded, or if OSX the timeout value was invalid"));

    default:
      memcached_set_errno(*instance, local_errno, MEMCACHED_AT, memcached_literal_param("poll"));
    }

    break;
  }

  memcached_quit_server(instance, true);

  if (memcached_has_error(instance))
  {
    return memcached_instance_error_return(instance);
  }

  return memcached_set_error(*instance, MEMCACHED_CONNECTION_FAILURE, MEMCACHED_AT, 
                             memcached_literal_param("number of attempts to call io_wait() failed"));
}









static bool io_flush(memcached_instance_st* instance, const bool with_flush, memcached_return_t& error){
  /*
   ** We might want to purge the input buffer if we haven't consumed
   ** any output yet... The test for the limits is the purge is inline
   ** in the purge function to avoid duplicating the logic..
 */
 //a variable that yedam defined..

  {
    WATCHPOINT_ASSERT(instance->fd != INVALID_SOCKET);

    if (memcached_purge(instance) == false)
    {
      return false;
    }
  }
  char *local_write_ptr= instance->write_buffer;
  size_t write_length= instance->write_buffer_offset;

  error= MEMCACHED_SUCCESS;

  WATCHPOINT_ASSERT(instance->fd != INVALID_SOCKET);
  /* Looking for memory overflows */
#if defined(DEBUG)
  if (write_length == MEMCACHED_MAX_BUFFER)
    WATCHPOINT_ASSERT(instance->write_buffer == local_write_ptr);
  WATCHPOINT_ASSERT((instance->write_buffer + MEMCACHED_MAX_BUFFER) >= (local_write_ptr + write_length));
#endif
  while (write_length){
    WATCHPOINT_ASSERT(instance->fd != INVALID_SOCKET);
    WATCHPOINT_ASSERT(write_length > 0);
    int flags;
    if (with_flush){
      flags= MSG_NOSIGNAL;
    }else{
      flags= MSG_NOSIGNAL|MSG_MORE;
    }

#if ENABLE_SOCKET_FUNCTIONS  
    ssize_t sent_length= ::send(instance->fd, local_write_ptr, write_length, flags);
#endif
    
#if ENABLE_MPI_FUNCTIONS
    int size;
    int rank;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
    ssize_t mpi_sent_length = 0;

    char first = local_write_ptr[0];

    if (first == 'g' && strncmp(local_write_ptr, "get ", 4) == 0) {
      target_server = instance->root->target_rank;

      const char *key_start = local_write_ptr + 4;
      const char *key_end = key_start;

      while ((key_end < local_write_ptr + write_length) &&
             (*key_end != '\r') &&
             (*key_end != '\n') &&
             (*key_end != ' ')) {
        key_end++;
      }

      size_t key_len = key_end - key_start;
      assert(key_len <= 64);

      client_bin_get_req_t req;
      memset(&req, 0, sizeof(req));

      req.cmd = BIN_GET;
      req.key_len = key_len;
      req.flag = 0;
      req.client_rank = rank;
      //req.hv = libhashkit_murmur3(key_start, key_len);
      memcpy(req.key, key_start, key_len);
      //printf("dpu에게 MPI_Send로 get 요청 보내기, target_server : %d\n", target_server);
      MPI_Send(&req, sizeof(req), MPI_BYTE, target_server, GET_REQ_TAG, MPI_COMM_WORLD);

      mpi_sent_length = write_length;
    } else {
      if (first == 's' && strncmp(local_write_ptr, "set ", 4) == 0) {
        target_server = instance->root->target_rank;
        const char *p = local_write_ptr + 4;
        const char *end = local_write_ptr + write_length;

        const char *key_start = p;
        while (p < end && *p != ' ') {
          p++;
        }

        size_t key_len = p - key_start;
        assert(key_len <= 64);

        p++; // skip space after key

        uint32_t flags = (uint32_t)strtoul(p, (char **)&p, 10);

        while (p < end && *p == ' ') {
          p++;
        }

        (void)strtoul(p, (char **)&p, 10); // exptime, 현재 구조체에는 안 넣음

        while (p < end && *p == ' ') {
          p++;
        }

        uint16_t value_len = (uint16_t)strtoul(p, (char **)&p, 10);
        assert(value_len <= 64);

        while (p < end && *p != '\n') {
          p++;
        }

        if (p < end) {
          p++; // value 시작 위치
        }

        const char *value_start = p;

        client_bin_set_req_t req;
        memset(&req, 0, sizeof(req));

        req.cmd = BIN_SET;
        req.key_len = (uint8_t)key_len;
        req.value_len = value_len;
        req.flag = flags;

        memcpy(req.key, key_start, key_len);
        memcpy(req.value, value_start, value_len);
        //printf("[client] 서버에게 메세지 보냄\n");
        MPI_Send(&req, sizeof(req), MPI_BYTE,
                target_server, SET_REQ_TAG, MPI_COMM_WORLD);

        mpi_sent_length = write_length;
    } else {
      fprintf(stderr, "unsupported command for binary MPI path: %.*s\n",
              (int)write_length, local_write_ptr);
      mpi_sent_length = write_length;
    }
  }
#endif
    int local_errno= get_socket_errno(); // We cache in case memcached_quit_server() modifies errno

#if ENABLE_SOCKET_FUNCTIONS
    if (sent_length == SOCKET_ERROR){
#endif

#if ENABLE_MPI_FUNCTIONS
    if(mpi_sent_length == SOCKET_ERROR){
#endif
#if 0 // @todo I should look at why we hit this bit of code hard frequently
      WATCHPOINT_ERRNO(get_socket_errno());
      WATCHPOINT_NUMBER(get_socket_errno());
#endif
      switch (get_socket_errno())
      {
      case ENOBUFS:
        continue;

#if EWOULDBLOCK != EAGAIN
      case EWOULDBLOCK:
#endif
      case EAGAIN:
        {
          /*
           * We may be blocked on write because the input buffer
           * is full. Let's check if we have room in our input
           * buffer for more data and retry the write before
           * waiting..
         */
          if (repack_input_buffer(instance) or process_input_buffer(instance)){
            continue;
          }
          memcached_return_t rc= io_wait(instance, POLLOUT);
          if (memcached_success(rc)){
            continue;
          }else if (rc == MEMCACHED_TIMEOUT){
            return false;
          }
      
          memcached_quit_server(instance, true);
          error= memcached_set_errno(*instance, local_errno, MEMCACHED_AT);
          return false;
        }
      case ENOTCONN:
      case EPIPE:
      default:
#if ENABLE_PRINT      
        printf("libmemcached/io.cc :: io_flush() call memcached_quit_server()2\n");
#endif          
        memcached_quit_server(instance, true);
        error= memcached_set_errno(*instance, local_errno, MEMCACHED_AT);
        WATCHPOINT_ASSERT(instance->fd == INVALID_SOCKET);
        return false;
      }
    }
#if ENABLE_SOCKET_FUNCTIONS
    instance->io_bytes_sent+= uint32_t(sent_length);

    local_write_ptr+= sent_length;
    write_length-= uint32_t(sent_length);
#endif

#if ENABLE_MPI_FUNCTIONS
    instance->io_bytes_sent+= uint32_t(mpi_sent_length);

    local_write_ptr+= mpi_sent_length;
    write_length-= uint32_t(mpi_sent_length);
#endif
  }

  WATCHPOINT_ASSERT(write_length == 0);
  instance->write_buffer_offset= 0;

  return true; //여기로 들어감
}











memcached_return_t memcached_io_wait_for_write(memcached_instance_st* instance)
{
  return io_wait(instance, POLLOUT);
}

memcached_return_t memcached_io_wait_for_read(memcached_instance_st* instance)
{
  return io_wait(instance, POLLIN);
}

static memcached_return_t _io_fill_with_status(memcached_instance_st* instance, MPI_Status *pre_probed_status){
#if ENABLE_SOCKET_FUNCTIONS
  ssize_t data_read;
#endif

  #if ENABLE_MPI_FUNCTIONS
    int data_read; //내가 대충 오류 안나게할라고 20으로 해둠
    char mpi_recv_buf[100];
    int rank;
    int size;
    MPI_Status mpi_recv_status;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

  #endif
  do
  {

#if ENABLE_SOCKET_FUNCTIONS
      data_read= ::recv(instance->fd, instance->read_buffer, MEMCACHED_MAX_BUFFER, MSG_NOSIGNAL);
      //printf("libmemcached/io.cc :: _io_fill() instance->read_buffer : %s\n", instance->read_buffer);
#endif

#if ENABLE_MPI_FUNCTIONS
    int err;
    if (pre_probed_status) {
      mpi_recv_status = *pre_probed_status;
    } else {
      err = MPI_Probe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &mpi_recv_status);
      if (err != MPI_SUCCESS) {
        data_read = SOCKET_ERROR;
        continue;
      }
    }
    //먼저 MPI_Probe로 어떤 메세지인지 파악하기(누구에게 왔는지, 어떤 태그값인지 ..)

    int count;
    int source = mpi_recv_status.MPI_SOURCE;
    int tag = mpi_recv_status.MPI_TAG;
    int count_err = MPI_Get_count(&mpi_recv_status, MPI_BYTE, &count);
    //printf("여기는 io_fill에서 get count까지 끝냄 source : %d | tag : %d | count : %d\n", source, tag, count);
    if (source < 0 || source >= size || count_err != MPI_SUCCESS ||
        count <= 0 || count >= MEMCACHED_MAX_BUFFER) {
      fprintf(stderr,
              "[client rank %d] invalid MPI status/count: source=%d tag=%d count=%d size=%d\n",
              rank, source, tag, count, size);
      MPI_Abort(MPI_COMM_WORLD, 1);
    }
    err = MPI_Recv(instance->read_buffer, count, MPI_BYTE,
            source,
            tag,
            MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    if (err == MPI_SUCCESS) {
      instance->read_buffer[count] = '\0';
    }
    //printf("[client] recv[%d] \"%s\" \n", mpi_recv_status.MPI_SOURCE, instance->read_buffer);
    //printf("client, [%d]에게 받은 메세지, \"%s\"\n", mpi_recv_status.MPI_SOURCE, instance->read_buffer);
    if (err == MPI_SUCCESS) {
      data_read = count;
    } else {
      data_read = SOCKET_ERROR;
    }
#endif

    int local_errno= get_socket_errno(); // We cache in case memcached_quit_server() modifies errno

    if (data_read == SOCKET_ERROR)
    {
#if ENABLE_PRINT 
      printf("libmemcached/io.cc :: data read is SOCKET ERROR\n");
#endif
      switch (get_socket_errno())
      {
      case EINTR: // We just retry
        continue;

      case ETIMEDOUT: // OSX
#if EWOULDBLOCK != EAGAIN
      case EWOULDBLOCK:
#endif
      case EAGAIN:
#ifdef __linux
      case ERESTART:
#endif
        {
          memcached_return_t io_wait_ret;
          if (memcached_success(io_wait_ret= io_wait(instance, POLLIN)))
          {
            continue;
          }

          return io_wait_ret;
        }

        /* fall through */

      case ENOTCONN: // Programmer Error
        WATCHPOINT_ASSERT(0);
      case ENOTSOCK:
        WATCHPOINT_ASSERT(0);
      case EBADF:
        assert_msg(instance->fd != INVALID_SOCKET, "Programmer error, invalid socket");
      case EINVAL:
      case EFAULT:
      case ECONNREFUSED:
      default:
        memcached_quit_server(instance, true);
        memcached_set_errno(*instance, local_errno, MEMCACHED_AT);
        break;
      }

      return memcached_instance_error_return(instance);
    }
    else if (data_read == 0)
    {
#if ENABLE_PRINT 
      printf("libmemcached/io.cc :: data read is 0\n");
#endif
      /*
        EOF. Any data received so far is incomplete
        so discard it. This always reads by byte in case of TCP
        and protocol enforcement happens at memcached_response()
        looking for '\n'. We do not care for UDB which requests 8 bytes
        at once. Generally, this means that connection went away. Since
        for blocking I/O we do not return 0 and for non-blocking case
        it will return EGAIN if data is not immediatly available.
      */
      memcached_quit_server(instance, true);
      return memcached_set_error(*instance, MEMCACHED_CONNECTION_FAILURE, MEMCACHED_AT, 
                                 memcached_literal_param("::rec() returned zero, server has disconnected"));
    }
    instance->io_wait_count._bytes_read+= data_read;
#if ENABLE_PRINT 
    printf("libmemcached/io.cc :: _io_fill() data read : %zu\n", data_read);
#endif
  } while (data_read <= 0);
  instance->io_bytes_sent= 0;
  instance->read_data_length= (size_t) data_read;
  instance->read_buffer_length= (size_t) data_read;
  instance->read_ptr= instance->read_buffer;
#if ENABLE_PRINT 
  printf("libmemcached/io.cc :: _io_fill() instance->read_buffer : %s \n", instance->read_buffer);
  printf("libmemcached/io.cc :: _io_fill() return\n");
#endif
  //memset(instance->read_buffer, 0, MEMCACHED_MAX_BUFFER);
  return MEMCACHED_SUCCESS;
}

static memcached_return_t _memcached_io_read(memcached_instance_st* instance,
                                             void *buffer, size_t length,
                                             ssize_t& nread,
                                             MPI_Status *pre_probed_status)
{
  assert_msg(instance, "Programmer error, memcached_io_read() recieved an invalid Instance"); // Programmer error
  char *buffer_ptr= static_cast<char *>(buffer);
  #if ENABLE_SOCKET_FUNCTIONS
  if (instance->fd == INVALID_SOCKET){
    return MEMCACHED_CONNECTION_FAILURE;
  }
  #endif

  while (length){
    if (instance->read_buffer_length == 0){
      memcached_return_t io_fill_ret;
      if (memcached_fatal(io_fill_ret= _io_fill_with_status(instance, pre_probed_status))){ 
        nread= -1;
        return io_fill_ret;
      }
      pre_probed_status = NULL;
    }
    if (length > 1){
      size_t difference= (length > instance->read_buffer_length) ? instance->read_buffer_length : length;
      // length 와 instance->read_buffer_length 중 더 작은 값을 넣기
      memcpy(buffer_ptr, instance->read_ptr, difference);
      length -= difference;
      instance->read_ptr+= difference;
      instance->read_buffer_length-= difference;
      buffer_ptr+= difference;
    }else{
      *buffer_ptr= *instance->read_ptr;
      instance->read_ptr++;
      instance->read_buffer_length--;
      buffer_ptr++;
      break;
    }
  }

  nread= ssize_t(buffer_ptr - (char*)buffer);

  return MEMCACHED_SUCCESS;
}

static memcached_return_t _io_fill(memcached_instance_st* instance)
{
  return _io_fill_with_status(instance, NULL);
}

memcached_return_t memcached_io_read(memcached_instance_st* instance,
                                     void *buffer, size_t length, ssize_t& nread)
{
  return _memcached_io_read(instance, buffer, length, nread, NULL);
}

#if ENABLE_MPI_FUNCTIONS
memcached_return_t memcached_io_read_with_status(memcached_instance_st* instance,
                                                 void *buffer, size_t length,
                                                 ssize_t& nread,
                                                 MPI_Status *status)
{
  return _memcached_io_read(instance, buffer, length, nread, status);
}
#endif

memcached_return_t memcached_io_slurp(memcached_instance_st* instance)
{
  assert_msg(instance, "Programmer error, invalid Instance");
  assert(memcached_is_udp(instance->root) == false);

  if (instance->fd == INVALID_SOCKET)
  {
    assert_msg(int(instance->state) <= int(MEMCACHED_SERVER_STATE_ADDRINFO), "Invalid socket state");
    return MEMCACHED_CONNECTION_FAILURE;
  }

  ssize_t data_read;
  char buffer[MEMCACHED_MAX_BUFFER];
  do
  {
    data_read= ::recv(instance->fd, instance->read_buffer, sizeof(buffer), MSG_NOSIGNAL);
    if (data_read == SOCKET_ERROR)
    {
      switch (get_socket_errno())
      {
      case EINTR: // We just retry
        continue;

      case ETIMEDOUT: // OSX
#if EWOULDBLOCK != EAGAIN
      case EWOULDBLOCK:
#endif
      case EAGAIN:
#ifdef __linux
      case ERESTART:
#endif
        if (memcached_success(io_wait(instance, POLLIN)))
        {
          continue;
        }
        return MEMCACHED_IN_PROGRESS;

        /* fall through */

      case ENOTCONN: // Programmer Error
        assert(0);
      case ENOTSOCK:
        assert(0);
      case EBADF:
        assert_msg(instance->fd != INVALID_SOCKET, "Invalid socket state");
      case EINVAL:
      case EFAULT:
      case ECONNREFUSED:
      default:
        return MEMCACHED_CONNECTION_FAILURE; // We want this!
      }
    }
  } while (data_read > 0);

  return MEMCACHED_CONNECTION_FAILURE;
}

static bool _io_write(memcached_instance_st* instance,
                      const void *buffer, size_t length, bool with_flush,
                      size_t& written)
{
#if ENABLE_PRINT
  printf("libmemcached/io.cc :: _io_write() \n");
#endif
  //assert(instance->fd != INVALID_SOCKET);
  assert(memcached_is_udp(instance->root) == false);

  const char *buffer_ptr= static_cast<const char *>(buffer);
#if ENABLE_PRINT
  printf("libmemcached/io.cc :: _io_write() buffer_ptr : %s\n", buffer_ptr);
#endif

  const size_t original_length= length;

  while (length)
  {
#if ENABLE_PRINT
    printf("libmemcached/io.cc :: _io_write() original_length : %zu\n", original_length);
#endif
    char *write_ptr;
    size_t buffer_end= MEMCACHED_MAX_BUFFER;
    size_t should_write= buffer_end -instance->write_buffer_offset;
    should_write= (should_write < length) ? should_write : length;

    write_ptr= instance->write_buffer + instance->write_buffer_offset;

    memcpy(write_ptr, buffer_ptr, should_write);
    instance->write_buffer_offset+= should_write;
    buffer_ptr+= should_write;
    length-= should_write;
#if ENABLE_PRINT
    printf("libmemcached/io.cc :: _io_write() write_ptr : %s\n", write_ptr);
    printf("libmemcached/io.cc :: _io_write() buffer_ptr : %s\n", buffer_ptr);
#endif
    if (instance->write_buffer_offset == buffer_end)
    {
      WATCHPOINT_ASSERT(instance->fd != INVALID_SOCKET);

      memcached_return_t rc;
#if ENABLE_PRINT
      printf("libmemcached/io.cc :: _io_write() io_flush\n");
#endif
      if (io_flush(instance, with_flush, rc) == false)
      {
        written= original_length -length;
#if ENABLE_PRINT
        printf("libmemcached/io.cc :: _io_write return false\n");
#endif
        return false;
      }
    }
  }

  if (with_flush) //여기로 들어감
  {
    memcached_return_t rc;
    WATCHPOINT_ASSERT(instance->fd != INVALID_SOCKET);
#if ENABLE_PRINT
    printf("libmemcached/io.cc :: _io_write - io_flush2\n");
#endif
  //printf("libmemcached/io.cc :: _io_write() 3\n");
    if (io_flush(instance, with_flush, rc) == false)
    {
      written= original_length -length;

      return false;
    }
  }
#if ENABLE_PRINT
  printf("libmemcached/io.cc :: _io_write return, written : %zu\n", written);
#endif
  written= original_length -length;
  //printf("libmemcached/io.cc :: _io_write() 4\n");
  return true;
}

bool memcached_io_write(memcached_instance_st* instance)
{
#if ENABLE_PRINT
  printf("libmemcached/io.cc - memcached_io_write()\n");
#endif
  size_t written;
  return _io_write(instance, NULL, 0, true, written);
}

//여기 들어감
ssize_t memcached_io_write(memcached_instance_st* instance,
                           const void *buffer, const size_t length, const bool with_flush)
{
  size_t written;
#if ENABLE_PRINT
  printf("libmemcached/io.cc - memcached_io_write()2, written : %zu\n", written);
#endif
  if (_io_write(instance, buffer, length, with_flush, written) == false)
  {
#if ENABLE_PRINT
    printf("libmemcached/io.cc - memcached_io_write() return -1\n");
#endif
    return -1;
  }
#if ENABLE_PRINT
  printf("libmemcached/io.cc - memcached_io_write() return ssize_t(written) : %zu \n", written);
#endif
  return ssize_t(written);
}

bool memcached_io_writev(memcached_instance_st* instance,
                         libmemcached_io_vector_st vector[],
                         const size_t number_of, const bool with_flush)
{
#if ENABLE_PRINT
  printf("libmemcached/io.cc :: memcached_io_writev()\n");
#endif
  //내가 이해하는 파라미터
  //instance : 서버 정보
  //vector : key,value 정보를 포함한 메세지
  //set은
  // " set key flag exptime value_length \r\n value \r\n"
  //get은
  // "get key \r\n" 이라, vector[0]이 null이냐 null이 아니냐에 따라 일단 get/set을 나눠볼 수 있을 것 같다.
  ssize_t complete_total= 0;
  ssize_t total= 0;

  for (size_t x= 0; x < number_of; x++, vector++)
  {
    complete_total+= vector->length;
    if (vector->length)
    { //여기 안에 들어감(get은 일단 들어감)
#if ENABLE_PRINT
      printf("libmemcached/io.cc :: memcached_io_writev() 2\n");
#endif
      size_t written;
      if ((_io_write(instance, vector->buffer, vector->length, false, written)) == false)
      //여기 안들어가네 ..
      {
#if ENABLE_PRINT
        printf("libmemcached/io.cc :: memcached_io_writev() 3\n");
#endif
        return false;
      }
#if ENABLE_PRINT
      printf("libmemcached/io.cc :: memcached_io_writev() 4\n");
#endif
      total+= written;
    }
  }
  
  if (with_flush)
  { //여기 들어감
#if ENABLE_PRINT
    printf("libmemcached/io.cc :: memcached_io_writev() 5\n");
#endif
    if (memcached_io_write(instance) == false)
    {
      //여기 안들어감
#if ENABLE_PRINT
       printf("libmemcached/io.cc :: memcached_io_writev()6\n");
#endif
      return false;
    }
  }
#if ENABLE_PRINT
  printf("libmemcached/io.cc :: memcached_io_writev() 7\n");
#endif
  //printf("libmemcached/io.cc :: memcached_io_writev() 7\n");
  return (complete_total == total);
}

void memcached_instance_st::start_close_socket()
{
  if (fd != INVALID_SOCKET)
  {
    shutdown(fd, SHUT_WR);
    options.is_shutting_down= true;
  }
}

void memcached_instance_st::reset_socket()
{
  if (fd != INVALID_SOCKET)
  {
    (void)closesocket(fd);
    fd= INVALID_SOCKET;
  }
}

void memcached_instance_st::close_socket()
{
  if (fd != INVALID_SOCKET)
  {
    int shutdown_options= SHUT_RD;
    if (options.is_shutting_down == false)
    {
      shutdown_options= SHUT_RDWR;
    }

    /* in case of death shutdown to avoid blocking at close() */
    if (shutdown(fd, shutdown_options) == SOCKET_ERROR and get_socket_errno() != ENOTCONN)
    {
      WATCHPOINT_NUMBER(fd);
      WATCHPOINT_ERRNO(get_socket_errno());
      WATCHPOINT_ASSERT(get_socket_errno());
    }

    reset_socket();
    state= MEMCACHED_SERVER_STATE_NEW;
  }

  state= MEMCACHED_SERVER_STATE_NEW;
  cursor_active_= 0;
  io_bytes_sent= 0;
  write_buffer_offset= size_t(root and memcached_is_udp(root) ? UDP_DATAGRAM_HEADER_LENGTH : 0);
  read_buffer_length= 0;
  read_ptr= read_buffer;
  options.is_shutting_down= false;
  memcached_server_response_reset(this);

  // We reset the version so that if we end up talking to a different server
  // we don't have stale server version information.
  major_version= minor_version= micro_version= UINT8_MAX;
}

memcached_instance_st* memcached_io_get_readable_server(Memcached *memc, memcached_return_t&)
{
#if ENABLE_PRINT
  printf("libmemcached/io.cc :: memcached_io_get_readable_server()\n");
#endif
#define MAX_SERVERS_TO_POLL 100
  struct pollfd fds[MAX_SERVERS_TO_POLL];
  nfds_t host_index= 0;

  for (uint32_t x= 0; x < memcached_server_count(memc) and host_index < MAX_SERVERS_TO_POLL; ++x)
  {
    memcached_instance_st* instance= memcached_instance_fetch(memc, x);

    if (instance->read_buffer_length > 0) /* I have data in the buffer */
    {
      return instance;
    }

    if (instance->response_count() > 0)
    {
      fds[host_index].events= POLLIN;
      fds[host_index].revents= 0;
      fds[host_index].fd= instance->fd;
      ++host_index;
    }
  }

  if (host_index < 2)
  {
    /* We have 0 or 1 server with pending events.. */
    for (uint32_t x= 0; x< memcached_server_count(memc); ++x)
    {
      memcached_instance_st* instance= memcached_instance_fetch(memc, x);

      if (instance->response_count() > 0)
      {
        return instance;
      }
    }

    return NULL;
  }

  int error= poll(fds, host_index, memc->poll_timeout);
  switch (error)
  {
  case -1:
    memcached_set_errno(*memc, get_socket_errno(), MEMCACHED_AT);
    /* FALLTHROUGH */
  case 0:
    break;

  default:
    for (nfds_t x= 0; x < host_index; ++x)
    {
      if (fds[x].revents & POLLIN)
      {
        for (uint32_t y= 0; y < memcached_server_count(memc); ++y)
        {
          memcached_instance_st* instance= memcached_instance_fetch(memc, y);

          if (instance->fd == fds[x].fd)
          {
            return instance;
          }
        }
      }
    }
  }

  return NULL;
}

/*
  Eventually we will just kill off the server with the problem.
*/
void memcached_io_reset(memcached_instance_st* instance)
{
  memcached_quit_server(instance, true);
}

/**
 * Read a given number of bytes from the server and place it into a specific
 * buffer. Reset the IO channel on this server if an error occurs.
 */
memcached_return_t memcached_safe_read(memcached_instance_st* instance,
                                       void *dta,
                                       const size_t size)
{
  size_t offset= 0;
  char *data= static_cast<char *>(dta);

  while (offset < size)
  {
    ssize_t nread;
    memcached_return_t rc;

    while (memcached_continue(rc= memcached_io_read(instance, data + offset, size - offset, nread))) { };

    if (memcached_failed(rc))
    {
      return rc;
    }

    offset+= size_t(nread);
  }

  return MEMCACHED_SUCCESS;
}

static memcached_return_t _memcached_io_readline(memcached_instance_st* instance,
                                                 char *buffer_ptr,
                                                 size_t size,
                                                 size_t& total_nr,
                                                 MPI_Status *pre_probed_status)
{
  total_nr= 0;
  bool line_complete= false;
  MPI_Status *status_for_next_fill = pre_probed_status;

  while (line_complete == false){
    if (instance->read_buffer_length == 0){
      ssize_t nread;
      memcached_return_t rc = _memcached_io_read(instance, buffer_ptr, 1, nread, pre_probed_status);
      status_for_next_fill = NULL;
      if (memcached_failed(rc) and rc == MEMCACHED_IN_PROGRESS){
          memcached_quit_server(instance, true);
          return memcached_set_error(*instance, rc, MEMCACHED_AT);
      }else if (memcached_failed(rc)){
          return rc;
      }

      if (*buffer_ptr == '\n'){
        line_complete= true;
      }

      ++buffer_ptr;
      ++total_nr;
    }

    /* Now let's look in the buffer and copy as we go! */
    while (instance->read_buffer_length and total_nr < size and line_complete == false){

      *buffer_ptr = *instance->read_ptr;
      if (*buffer_ptr == '\n'){
        line_complete = true;
      }
      --instance->read_buffer_length;
      ++instance->read_ptr;
      ++total_nr;
      ++buffer_ptr;
    }
    if (total_nr == size){
      return MEMCACHED_PROTOCOL_ERROR;
    }
  }
  return MEMCACHED_SUCCESS;
}

memcached_return_t memcached_io_readline(memcached_instance_st* instance,
                                         char *buffer_ptr,
                                         size_t size,
                                         size_t& total_nr)
{
  return _memcached_io_readline(instance, buffer_ptr, size, total_nr, NULL);
}

#if ENABLE_MPI_FUNCTIONS
memcached_return_t memcached_io_readline_with_status(memcached_instance_st* instance,
                                                     char *buffer_ptr,
                                                     size_t size,
                                                     size_t& total_nr,
                                                     MPI_Status *status)
{
  return _memcached_io_readline(instance, buffer_ptr, size, total_nr, status);
}
#endif
