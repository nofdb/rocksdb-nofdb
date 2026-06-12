#include <cstdint>
#include <iostream>
#include <string>
#include <cstring>
#include <cstdio>
#include <cassert>
#include <cstdlib>

#include "../io/nof_client.h"
#include "../io/nof_initiator.h"

// spdk
#include <spdk/stdinc.h>
#include <spdk/config.h>
#include <spdk/env.h>
#include <spdk/fd.h>
#include <spdk/nvme.h>
#include <spdk/vmd.h>
#include <spdk/queue.h>
#include <spdk/string.h>
#include <spdk/nvme_intel.h>
#include <spdk/histogram_data.h>
#include <spdk/endian.h>
#include <spdk/dif.h>
#include <spdk/util.h>
#include <spdk/log.h>
#include <spdk/likely.h>
#include <spdk/sock.h>
#include <spdk/zipf.h>
#include <spdk/nvmf.h>

using namespace std;

#define HELP_RETURN_CODE UINT16_MAX

struct nof_client_entry {
  NoFClient *nofcli;

	TAILQ_ENTRY(nof_client_entry)	link;
	uint32_t		io_size_blocks = 0; // The I/O size of the test (in block_size units)
	uint64_t		size_in_ios = 0; // The size of the entire device (in io_size units)
	uint32_t		block_size = 0;
	unsigned int		seed = 0;
	struct spdk_zipf	*zipf = NULL;
	char			name[1024];
};

static const double g_latency_cutoffs[] = {
	0.01, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.98, 0.99,
	0.995, 0.999, 0.9999, 0.99999, 0.999999, 0.9999999, -1,
};

struct nof_client_worker_stats {
	uint64_t		io_submitted = 0;
	uint64_t		io_completed = 0;
	uint64_t		last_io_completed = 0;
	uint64_t		total_tsc = 0;
	uint64_t		min_tsc = 0;
	uint64_t		max_tsc = 0;
	uint64_t		last_tsc = 0;
};

struct nof_client_worker_ctx {
	nof_client_entry	*entry = nullptr;
	struct nof_client_worker_stats	stats = {};
	uint64_t		offset_in_ios = 0;
	bool			is_draining = 0;

	TAILQ_ENTRY(nof_client_worker_ctx)	link;

	TAILQ_HEAD(, perf_task)		queued_tasks;

	TAILQ_HEAD(, perf_task)		completion_tasks;

	struct spdk_histogram_data	*histogram = nullptr;
	int				status = 0;
	vector<perf_task*>		local_io_tasks;
};

struct perf_task {
	struct nof_client_worker_ctx	*nofcli_ctx;
	struct iovec		*iovs; /* array of iovecs to transfer. */
	int			iovcnt; /* Number of iovecs in iovs array. */
	int			iovpos; /* Current iovec position. */
	uint32_t		iov_offset; /* Offset in current iovec. */
	struct iovec		md_iov;
	TAILQ_ENTRY(perf_task)	link;
	NoFIOHandle		nof_handle;
	uint64_t		submit_tsc = 0;
	bool			in_flight = false;
};

struct worker_thread {
	TAILQ_HEAD(, nof_client_worker_ctx)	nofcli_ctx;
	TAILQ_ENTRY(worker_thread)	link;
	unsigned			lcore;
};

static uint32_t g_io_unit_size = (UINT32_MAX & (~0x03));

// static int g_outstanding_commands;

// static bool g_latency_ssd_tracking_enable;
static int g_latency_sw_tracking_level;

static bool g_vmd;
static const char *g_workload_type;
static TAILQ_HEAD(, nof_client_entry) g_client = TAILQ_HEAD_INITIALIZER(g_client);
static uint32_t g_num_nofcli;
static TAILQ_HEAD(, worker_thread) g_workers = TAILQ_HEAD_INITIALIZER(g_workers);
static uint32_t g_num_workers = 0;
static bool g_use_every_core = false;
static uint32_t g_main_core;
static pthread_barrier_t g_worker_start_barrier;

static uint64_t g_tsc_rate;

static bool g_monitor_perf_cores = false;

static uint32_t g_io_align = 0x200;
static bool g_io_align_specified;
static uint32_t g_io_size_bytes;
static uint32_t g_metacfg_pract_flag;
static uint32_t g_metacfg_prchk_flags;
static int g_rw_percentage = -1;
static int g_is_random;
static uint32_t g_queue_depth;
static int g_nr_io_queues_per_ns = 1;
static int g_nr_unused_io_queues;
static int g_time_in_sec;
static uint64_t g_number_ios;
static uint64_t g_elapsed_time_in_usec;
static int g_warmup_time_in_sec;
static uint32_t g_max_completions;
static uint32_t g_disable_sq_cmb;
static bool g_warn;
static bool g_header_digest;
static bool g_data_digest;
static bool g_no_shn_notification;
static bool g_mix_specified;
/* The flag is used to exit the program while keep alive fails on the transport */
static bool g_exit;
/* Default to 10 seconds for the keep alive value. This value is arbitrary. */
static uint32_t g_keep_alive_timeout_in_ms = 10000;
static bool g_continue_on_error = false;
static uint32_t g_quiet_count = 1;
static double g_zipf_theta;
/* Set default io_queue_size to UINT16_MAX, NVMe driver will then reduce this
 * to MQES to maximize the io_queue_size as much as possible.
 */
static uint32_t g_io_queue_size = UINT16_MAX;

static uint32_t g_sock_zcopy_threshold;
static char *g_sock_threshold_impl;

static uint8_t g_transport_tos = 0;

static uint32_t g_rdma_srq_size;
uint8_t *g_psk = NULL;

static string g_transport_s;

NoFInitiator* g_nof_initiator;

/* When user specifies -Q, some error messages are rate limited.  When rate
 * limited, we only print the error message every g_quiet_count times the
 * error occurs.
 *
 * Note: the __count is not thread safe, meaning the rate limiting will not
 * be exact when running perf with multiple thread with lots of errors.
 * Thread-local __count would mean rate-limiting per thread which doesn't
 * seem as useful.
 */
#define RATELIMIT_LOG(...) \
	{								\
		static uint64_t __count = 0;				\
		if ((__count % g_quiet_count) == 0) {			\
			if (__count > 0 && g_quiet_count > 1) {		\
				fprintf(stderr, "Message suppressed %" PRIu32 " times: ",	\
					g_quiet_count - 1);		\
			}						\
			fprintf(stderr, __VA_ARGS__);			\
		}							\
		__count++;						\
	}

static bool g_dump_transport_stats;
static pthread_mutex_t g_stats_mutex;

#define MAX_ALLOWED_PCI_DEVICE_NUM 128
static struct spdk_pci_addr g_allowed_pci_addr[MAX_ALLOWED_PCI_DEVICE_NUM];

static int g_file_optind; /* Index of first filename in argv */

static void
perf_set_sock_opts(const char *impl_name, const char *field, uint32_t val, const char *valstr)
{
	struct spdk_sock_impl_opts sock_opts = {};
	size_t opts_size = sizeof(sock_opts);
	int rc;

	rc = spdk_sock_impl_get_opts(impl_name, &sock_opts, &opts_size);
	if (rc != 0) {
		if (errno == EINVAL) {
			fprintf(stderr, "Unknown sock impl %s\n", impl_name);
		} else {
			fprintf(stderr, "Failed to get opts for sock impl %s: error %d (%s)\n", impl_name, errno,
				strerror(errno));
		}
		return;
	}

	if (opts_size != sizeof(sock_opts)) {
		fprintf(stderr, "Warning: sock_opts size mismatch. Expected %zu, received %zu\n",
			sizeof(sock_opts), opts_size);
		opts_size = sizeof(sock_opts);
	}

	if (!field) {
		fprintf(stderr, "Warning: no socket opts field specified\n");
		return;
	} else if (strcmp(field, "enable_zerocopy_send_client") == 0) {
		sock_opts.enable_zerocopy_send_client = val;
	} else if (strcmp(field, "tls_version") == 0) {
		sock_opts.tls_version = val;
	} else if (strcmp(field, "ktls") == 0) {
		sock_opts.enable_ktls = val;
	} else if (strcmp(field, "psk_path") == 0) {
		if (!valstr) {
			fprintf(stderr, "No socket opts value specified\n");
			return;
		}
		g_psk = static_cast<uint8_t*>(calloc(1, SPDK_TLS_PSK_MAX_LEN + 1));
		if (g_psk == NULL) {
			fprintf(stderr, "Failed to allocate memory for psk\n");
			return;
		}
		FILE *psk_file = fopen(valstr, "r");
		if (psk_file == NULL) {
			fprintf(stderr, "Could not open PSK file\n");
			return;
		}
		if (fscanf(psk_file, "%" SPDK_STRINGIFY(SPDK_TLS_PSK_MAX_LEN) "s", g_psk) != 1) {
			fprintf(stderr, "Could not retrieve PSK from file\n");
			fclose(psk_file);
			return;
		}
		if (fclose(psk_file)) {
			fprintf(stderr, "Failed to close PSK file\n");
			return;
		}
	} else if (strcmp(field, "zerocopy_threshold") == 0) {
		sock_opts.zerocopy_threshold = val;
	} else {
		fprintf(stderr, "Warning: invalid or unprocessed socket opts field: %s\n", field);
		return;
	}

	if (spdk_sock_impl_set_opts(impl_name, &sock_opts, opts_size)) {
		fprintf(stderr, "Failed to set %s: %d for sock impl %s : error %d (%s)\n", field, val, impl_name,
			errno, strerror(errno));
	}
}

static int
nvme_perf_allocate_iovs(struct perf_task *task, void *buf, uint32_t length)
{
	int iovpos = 0;
	struct iovec *iov;
	uint32_t offset = 0;

	task->iovcnt = SPDK_CEIL_DIV(length, (uint64_t)g_io_unit_size);
	task->iovs = new struct iovec[task->iovcnt]();
	if (!task->iovs) {
		return -1;
	}

	while (length > 0) {
		iov = &task->iovs[iovpos];
		iov->iov_len = spdk_min(length, g_io_unit_size);
		iov->iov_base = static_cast<char*>(buf) + offset;
		length -= iov->iov_len;
		offset += iov->iov_len;
		iovpos++;
	}

	return 0;
}

static void
nof_client_setup_payload(struct perf_task *task, uint8_t pattern)
{
	uint32_t max_io_size_bytes, max_io_md_size;
	void *buf;
	int rc;

	max_io_size_bytes = g_io_size_bytes;
	buf = spdk_dma_zmalloc(max_io_size_bytes, g_io_align, NULL);
	if (buf == NULL) {
		fprintf(stderr, "task->buf spdk_dma_zmalloc failed\n");
		exit(1);
	}
	memset(buf, pattern, max_io_size_bytes);

	rc = nvme_perf_allocate_iovs(task, buf, max_io_size_bytes);
	if (rc < 0) {
		fprintf(stderr, "perf task failed to allocate iovs\n");
		spdk_dma_free(buf);
		exit(1);
	}
}

static struct perf_task *
allocate_task(struct nof_client_worker_ctx *nofcli_ctx, int queue_depth)
{
	struct perf_task *task;

	task = new perf_task;
	if (task == NULL) {
		fprintf(stderr, "Out of memory allocating tasks\n");
		exit(1);
	}

	nof_client_setup_payload(task, queue_depth % 8 + 1);
	task->nofcli_ctx = nofcli_ctx;
	return task;
}

static void
submit_io(struct nof_client_worker_ctx *nofcli_ctx, int queue_depth)
{
	vector<perf_task*>& task_vec = nofcli_ctx->local_io_tasks;
	if(task_vec.empty()){
		for(int i=0; i<queue_depth; i++) {
			struct perf_task *task = allocate_task(nofcli_ctx, queue_depth);
			task_vec.emplace_back(task);
		}
	} 

	struct nof_client_entry		*entry = nofcli_ctx->entry;	

#ifdef NOF_SUBMIT_CHECK_CLIENT_TEST
	entry->nofcli->poll_local_completions(g_max_completions);

	for(auto task: task_vec) {
		if (!task->in_flight) {
			continue;
		}
		NoFIOCompletionStatus status =
			entry->nofcli->check_local_completion(task->nof_handle);
		if (status == NoFIOCompletionStatus::InProgress) {
			continue;
		}

		uint64_t tsc_diff = spdk_get_ticks() - task->submit_tsc;
		if (spdk_unlikely(status != NoFIOCompletionStatus::Succeeded)) {
			fprintf(stderr, "nof client submit/check I/O failed\n");
			if (!g_continue_on_error) {
				nofcli_ctx->status = 1;
				nofcli_ctx->is_draining = true;
			}
		} else {
			nofcli_ctx->stats.io_completed++;
			nofcli_ctx->stats.total_tsc += tsc_diff;
			if (spdk_unlikely(nofcli_ctx->stats.min_tsc > tsc_diff)) {
				nofcli_ctx->stats.min_tsc = tsc_diff;
			}
			if (spdk_unlikely(nofcli_ctx->stats.max_tsc < tsc_diff)) {
				nofcli_ctx->stats.max_tsc = tsc_diff;
			}
			if (spdk_unlikely(g_latency_sw_tracking_level > 0)) {
				spdk_histogram_data_tally(nofcli_ctx->histogram, tsc_diff);
			}
		}
		entry->nofcli->reap_local_io(&task->nof_handle);
		task->in_flight = false;
	}

	if (spdk_unlikely(nofcli_ctx->is_draining)) {
		bool all_done = true;
		for(auto task: task_vec) {
			if (task->in_flight) {
				all_done = false;
				break;
			}
		}
		if (all_done) {
			for(auto task: task_vec){
				spdk_dma_free(task->iovs[0].iov_base);
				delete[] task->iovs;
				delete task;
			}
			task_vec.clear();
		}
		return;
	}

	for(auto task: task_vec) {
		if (task->in_flight) {
			continue;
		}
		if (spdk_unlikely(g_number_ios &&
				  nofcli_ctx->stats.io_submitted >= g_number_ios)) {
			nofcli_ctx->is_draining = true;
			break;
		}

		uint64_t		offset_in_ios;
		if (entry->zipf) {
			offset_in_ios = spdk_zipf_generate(entry->zipf);
		} else if (g_is_random) {
			offset_in_ios = rand_r(&entry->seed) % entry->size_in_ios;
		} else {
			offset_in_ios = nofcli_ctx->offset_in_ios++;
			if (nofcli_ctx->offset_in_ios == entry->size_in_ios) {
				nofcli_ctx->offset_in_ios = 0;
			}
		}
		uint64_t lba = offset_in_ios * entry->io_size_blocks * entry->block_size;

		bool is_read = false;
		if ((g_rw_percentage == 100) ||
				(g_rw_percentage != 0 && ((rand_r(&entry->seed) % 100) < g_rw_percentage))) {
			is_read = true;
		}
		if (spdk_unlikely(is_read)) {
			task->submit_tsc = spdk_get_ticks();
			int rc = entry->nofcli->submit_local_read(
				lba, g_io_size_bytes, task->iovs[0].iov_base, &task->nof_handle);
			nofcli_ctx->stats.io_submitted++;
			if (spdk_unlikely(rc != 0 && task->nof_handle.impl == nullptr)) {
				fprintf(stderr, "nof client submit/check read submit failed\n");
				if (!g_continue_on_error) {
					nofcli_ctx->status = 1;
					nofcli_ctx->is_draining = true;
					break;
				}
			}
			task->in_flight = task->nof_handle.impl != nullptr;
			continue;
		}

		task->submit_tsc = spdk_get_ticks();
		int rc = entry->nofcli->submit_local_replicated_write(
			lba, g_io_size_bytes, task->iovs[0].iov_base, &task->nof_handle);
		nofcli_ctx->stats.io_submitted++;
		if (spdk_unlikely(rc != 0 && task->nof_handle.impl == nullptr)) {
			fprintf(stderr, "nof client submit/check write submit failed\n");
			if (!g_continue_on_error) {
				nofcli_ctx->status = 1;
				nofcli_ctx->is_draining = true;
				break;
			}
		}
		task->in_flight = task->nof_handle.impl != nullptr;
	}
#else
	for(auto task: task_vec) {
		uint64_t		offset_in_ios;
		if(spdk_unlikely(nofcli_ctx->is_draining)){
			break;
		}
		// offset is the granularity of io_size.
		if (entry->zipf) {
			offset_in_ios = spdk_zipf_generate(entry->zipf);
		} else if (g_is_random) {
			offset_in_ios = rand_r(&entry->seed) % entry->size_in_ios;
		} else {
			offset_in_ios = nofcli_ctx->offset_in_ios++;
			if (nofcli_ctx->offset_in_ios == entry->size_in_ios) {
				nofcli_ctx->offset_in_ios = 0;
			}
		}
		uint64_t lba = offset_in_ios * entry->io_size_blocks * entry->block_size;

		bool is_read = false;
		if ((g_rw_percentage == 100) ||
				(g_rw_percentage != 0 && ((rand_r(&entry->seed) % 100) < g_rw_percentage))) {
			is_read = true;
		}

		uint64_t submit_tsc = spdk_get_ticks();
		NoFIOResult ack = is_read ?
			entry->nofcli->read_blocking(lba, g_io_size_bytes, task->iovs[0].iov_base) :
			entry->nofcli->write_replicated_blocking(lba, g_io_size_bytes, task->iovs[0].iov_base);
		uint64_t tsc_diff = spdk_get_ticks() - submit_tsc;
		nofcli_ctx->stats.io_submitted++;

		if (spdk_unlikely(ack != NoFOpAck::Succeeded)) {
			fprintf(stderr, "nof client blocking read/write failed\n");
			if (!g_continue_on_error) {
				nofcli_ctx->status = 1;
				nofcli_ctx->is_draining = true;
				break;
			}
		} else {
			nofcli_ctx->stats.io_completed++;
			nofcli_ctx->stats.total_tsc += tsc_diff;
			if (spdk_unlikely(nofcli_ctx->stats.min_tsc > tsc_diff)) {
				nofcli_ctx->stats.min_tsc = tsc_diff;
			}
			if (spdk_unlikely(nofcli_ctx->stats.max_tsc < tsc_diff)) {
				nofcli_ctx->stats.max_tsc = tsc_diff;
			}
			if (spdk_unlikely(g_latency_sw_tracking_level > 0)) {
				spdk_histogram_data_tally(nofcli_ctx->histogram, tsc_diff);
			}
		}
		if (spdk_unlikely(g_number_ios && nofcli_ctx->stats.io_submitted >= g_number_ios)) {
			nofcli_ctx->is_draining = true;
		}
	}
	if (spdk_unlikely(nofcli_ctx->is_draining)) {
		for(auto task: task_vec){
			spdk_dma_free(task->iovs[0].iov_base);
			delete[] task->iovs;
			delete task;
		}	
		task_vec.clear();
	}
#endif
}

static int
init_nof_client_worker_ctx(struct nof_client_worker_ctx *nofcli_ctx)
{
	TAILQ_INIT(&nofcli_ctx->queued_tasks);
	TAILQ_INIT(&nofcli_ctx->completion_tasks);
	if (nofcli_ctx->entry->nofcli->prepare_local_io() != 0) {
		fprintf(stderr, "nof client prepare_local_io failed\n");
		return -1;
	}
	return 0;
}

static void
cleanup_nof_client_worker_ctx(struct nof_client_worker_ctx *nofcli_ctx)
{
	struct perf_task *task, *ttask;

	for(auto local_io_task: nofcli_ctx->local_io_tasks){
		if (local_io_task->in_flight) {
			nofcli_ctx->entry->nofcli->wait_local_completion(&local_io_task->nof_handle);
			nofcli_ctx->entry->nofcli->reap_local_io(&local_io_task->nof_handle);
			local_io_task->in_flight = false;
		}
		spdk_dma_free(local_io_task->iovs[0].iov_base);
		delete[] local_io_task->iovs;
		delete local_io_task;
	}
	nofcli_ctx->local_io_tasks.clear();
	nofcli_ctx->entry->nofcli->cleanup_local_io();

	TAILQ_FOREACH_SAFE(task, &nofcli_ctx->queued_tasks, link, ttask) {
		TAILQ_REMOVE(&nofcli_ctx->queued_tasks, task, link);
	}
}

static void
print_periodic_performance(bool warmup)
{
	uint64_t io_this_second;
	double mb_this_second;
	struct worker_thread *worker;
	struct nof_client_worker_ctx *nofcli_ctx;

	if (!isatty(STDOUT_FILENO)) {
		/* Don't print periodic stats if output is not going
		 * to a terminal.
		 */
		return;
	}
	io_this_second = 0;
	TAILQ_FOREACH(worker, &g_workers, link) {
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			io_this_second += nofcli_ctx->stats.io_completed - nofcli_ctx->stats.last_io_completed;
			nofcli_ctx->stats.last_io_completed = nofcli_ctx->stats.io_completed;
		}
	}
	mb_this_second = (double)io_this_second * g_io_size_bytes / (1024 * 1024);

	printf("%s%9ju IOPS, %8.2f MiB/s", warmup ? "[warmup] " : "", io_this_second, mb_this_second);
	printf("\r");
	fflush(stdout);
}

static int
work_fn(void *arg)
{
	uint64_t tsc_start, tsc_end, tsc_current, tsc_next_print;
	struct worker_thread *worker = (struct worker_thread *) arg;
	struct nof_client_worker_ctx *nofcli_ctx = NULL;
	uint32_t unfinished_nofcli_ctx;
	bool warmup = false;
	int rc;
	int64_t check_rc;
	uint64_t check_now;
	TAILQ_HEAD(, perf_task)	swap;
	struct perf_task *task;

	if(g_max_completions == 0) {
		g_max_completions = g_queue_depth;
	}

	TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
		if (init_nof_client_worker_ctx(nofcli_ctx) != 0) {
			printf("ERROR: init_nof_client_worker_ctx() failed\n");
			/* Wait on barrier to avoid blocking of successful workers */
			pthread_barrier_wait(&g_worker_start_barrier);
			nofcli_ctx->status = 1;
			return 1;
		}
	}

	rc = pthread_barrier_wait(&g_worker_start_barrier);
	if (rc != 0 && rc != PTHREAD_BARRIER_SERIAL_THREAD) {
		printf("ERROR: failed to wait on thread start barrier\n");
		nofcli_ctx->status = 1;
		return 1;
	}

	tsc_start = spdk_get_ticks();
	tsc_current = tsc_start;
	tsc_next_print = tsc_current + g_tsc_rate;

	if (g_warmup_time_in_sec) {
		warmup = true;
		tsc_end = tsc_current + g_warmup_time_in_sec * g_tsc_rate;
	} else {
		tsc_end = tsc_current + g_time_in_sec * g_tsc_rate;
	}

	
	TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
		submit_io(nofcli_ctx, g_queue_depth);
	}

	while (spdk_likely(!g_exit)) {
		bool all_draining = true;

		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			submit_io(nofcli_ctx, g_queue_depth);
			if (!nofcli_ctx->is_draining) {
				all_draining = false;
			}
		}

		if (spdk_unlikely(all_draining)) {
			break;
		}

		tsc_current = spdk_get_ticks();

		if (worker->lcore == g_main_core && tsc_current > tsc_next_print) {
			tsc_next_print += g_tsc_rate;
			print_periodic_performance(warmup);
		}

		if (tsc_current > tsc_end) {
			if (warmup) {
				/* Update test start and end time, clear statistics */
				tsc_start = spdk_get_ticks();
				tsc_end = tsc_start + g_time_in_sec * g_tsc_rate;

				TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
					nofcli_ctx->stats = {};
					nofcli_ctx->stats.min_tsc = UINT64_MAX;
					spdk_histogram_data_reset(nofcli_ctx->histogram);
				}

				if (worker->lcore == g_main_core && isatty(STDOUT_FILENO)) {
					/* warmup stage prints a longer string to stdout, need to erase it */
					printf("%c[2K", 27);
				}
				warmup = false;
			} else {
				break;
			}
		}
	}

	if (worker->lcore == g_main_core) {
		g_elapsed_time_in_usec = (tsc_current - tsc_start) * SPDK_SEC_TO_USEC / g_tsc_rate;
	}

	TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
		cleanup_nof_client_worker_ctx(nofcli_ctx);
	}

	return 0;
}

static void
usage(char *program_name)
{
	printf("%s options", program_name);
	printf("\n\n");
	printf("==== BASIC OPTIONS ====\n\n");
	printf("\t-q, --io-depth <val> io depth\n");
	printf("\t-o, --io-size <val> io size in bytes\n");
	printf("\t-w, --io-pattern <pattern> io pattern type, must be one of\n");
	printf("\t\t(read, write, randread, randwrite, rw, randrw)\n");

	printf("\t-M, --rwmixread <0-100> rwmixread (100 for reads, 0 for writes)\n");
	printf("\t-t, --time <sec> time in seconds\n");
	printf("\t-a, --warmup-time <sec> warmup time in seconds\n");
	printf("\t-c, --core-mask <mask> core mask for I/O submission/completion.\n");
	printf("\t\t(default: 1)\n");
	printf("\t-r, --transport <fmt> Transport ID for local PCIe NVMe or NVMeoF\n");
	printf("\t\t Format: 'key:value [key:value] ...'\n");
	printf("\t\t Keys:\n");
	printf("\t\t  trtype      Transport type (e.g. PCIe, RDMA)\n");
	printf("\t\t  adrfam      Address family (e.g. IPv4, IPv6)\n");
	printf("\t\t  traddr      Transport address (e.g. 0000:04:00.0 for PCIe or 192.168.100.8 for RDMA)\n");
	printf("\t\t  trsvcid     Transport service identifier (e.g. 4420)\n");
	printf("\t\t  subnqn      Subsystem NQN (default: %s)\n", SPDK_NVMF_DISCOVERY_NQN);
	printf("\t\t  ns          NVMe namespace ID (all active namespaces are used by default)\n");
	printf("\t\t  hostnqn     Host NQN\n");
	printf("\t\t Example: -r 'trtype:PCIe traddr:0000:04:00.0' for PCIe or\n");
	printf("\t\t          -r 'trtype:RDMA adrfam:IPv4 traddr:192.168.100.8 trsvcid:4420' for NVMeoF\n");
	printf("\t\t Note: can be specified multiple times to test multiple disks/targets.\n");
	printf("\n");

	printf("==== ADVANCED OPTIONS ====\n\n");
	printf("\t--use-every-core for each namespace, I/Os are submitted from all cores\n");
	printf("\t--io-queue-size <val> size of NVMe IO queue. Default: maximum allowed by controller\n");
	printf("\t-O, --io-unit-size io unit size in bytes (4-byte aligned) for SPDK driver. default: same as io size\n");
	printf("\t-P, --num-qpairs <val> number of io queues per namespace. default: 1\n");
	printf("\t-U, --num-unused-qpairs <val> number of unused io queues per controller. default: 0\n");
	printf("\t-A, --buffer-alignment IO buffer alignment. Must be power of 2 and not less than cache line (%u)\n",
	       SPDK_CACHE_LINE_SIZE);
	printf("\t-s, --hugemem-size <MB> DPDK huge memory size in MB.\n");
	printf("\t-g, --mem-single-seg use single file descriptor for DPDK memory segments\n");
	printf("\t-C, --max-completion-per-poll <val> max completions per poll\n");
	printf("\t\t(default: 0 - unlimited)\n");
	printf("\t-i, --shmem-grp-id <id> shared memory group ID\n");
	printf("\t-d, --number-ios <val> number of I/O to perform per thread on each namespace. Note: this is additional exit criteria.\n");
	printf("\t\t(default: 0 - unlimited)\n");
	printf("\t-e, --metadata <fmt> metadata configuration\n");
	printf("\t\t Keys:\n");
	printf("\t\t  PRACT      Protection Information Action bit (PRACT=1 or PRACT=0)\n");
	printf("\t\t  PRCHK      Control of Protection Information Checking (PRCHK=GUARD|REFTAG|APPTAG)\n");
	printf("\t\t Example: -e 'PRACT=0,PRCHK=GUARD|REFTAG|APPTAG'\n");
	printf("\t\t          -e 'PRACT=1,PRCHK=GUARD'\n");
	printf("\t-F, --zipf <theta> use zipf distribution for random I/O\n");
	printf("\t--iova-mode <mode> specify DPDK IOVA mode: va|pa\n");
	printf("\t--no-huge, SPDK is run without hugepages\n");
	printf("\n");

	printf("==== PCIe OPTIONS ====\n\n");
	printf("\t-b, --allowed-pci-addr <addr> allowed local PCIe device address\n");
	printf("\t\t Example: -b 0000:d8:00.0 -b 0000:d9:00.0\n");
	printf("\t-V, --enable-vmd enable VMD enumeration\n");
	printf("\t-D, --disable-sq-cmb disable submission queue in controller memory buffer, default: enabled\n");
	printf("\n");

	printf("==== TCP OPTIONS ====\n\n");
	printf("\t-S, --default-sock-impl <impl> set the default sock impl, e.g. \"posix\"\n");
	printf("\t--disable-ktls disable Kernel TLS. Only valid for ssl impl. Default for ssl impl\n");
	printf("\t--enable-ktls enable Kernel TLS. Only valid for ssl impl\n");
	printf("\t--tls-version <val> TLS version to use. Only valid for ssl impl. Default: 0 (auto-negotiation)\n");
	printf("\t--psk-path <val> Path to PSK file (only applies when sock_impl == ssl)\n");
	printf("\t--psk-identity <val> Default PSK ID, e.g. psk.spdk.io (only applies when sock_impl == ssl)\n");
	printf("\t--zerocopy-threshold <val> data is sent with MSG_ZEROCOPY if size is greater than this val. Default: 0 to disable it\n");
	printf("\t--zerocopy-threshold-sock-impl <impl> specify the sock implementation to set zerocopy_threshold\n");
	printf("\t-z, --disable-zcopy <impl> disable zero copy send for the given sock implementation. Default for posix impl\n");
	printf("\t-Z, --enable-zcopy <impl> enable zero copy send for the given sock implementation\n");
	printf("\t-k, --keepalive <ms> keep alive timeout period in millisecond\n");
	printf("\t-H, --enable-tcp-hdgst enable header digest for TCP transport, default: disabled\n");
	printf("\t-I, --enable-tcp-ddgst enable data digest for TCP transport, default: disabled\n");
	printf("\n");

	printf("==== RDMA OPTIONS ====\n\n");
	printf("\t--transport-tos <val> specify the type of service for RDMA transport. Default: 0 (disabled)\n");
	printf("\t--rdma-srq-size <val> The size of a shared rdma receive queue. Default: 0 (disabled)\n");
	printf("\t-k, --keepalive <ms> keep alive timeout period in millisecond\n");
	printf("\n");

	printf("==== LOGGING ====\n\n");
	printf("\t-L, --enable-sw-latency-tracking enable latency tracking via sw, default: disabled\n");
	printf("\t\t-L for latency summary, -LL for detailed histogram\n");
	printf("\t-l, --enable-ssd-latency-tracking enable latency tracking via ssd (if supported), default: disabled\n");
	printf("\t-N, --no-shst-notification no shutdown notification process for controllers, default: disabled\n");
	printf("\t-Q, --continue-on-error <val> Do not stop on error. Log I/O errors every N times (default: 1)\n");
	spdk_log_usage(stdout, "\t-T");
	printf("\t-m, --cpu-usage display real-time overall cpu usage on used cores\n");
#ifdef DEBUG
	printf("\t-G, --enable-debug enable debug logging\n");
#else
	printf("\t-G, --enable-debug enable debug logging (flag disabled, must reconfigure with --enable-debug)\n");
#endif
	printf("\t--transport-stats dump transport statistics\n");
	printf("\n\n");
}

static void
check_cutoff(void *ctx, uint64_t start, uint64_t end, uint64_t count,
	     uint64_t total, uint64_t so_far)
{
	double so_far_pct;
	double **cutoff = static_cast<double**>(ctx);

	if (count == 0) {
		return;
	}

	so_far_pct = (double)so_far / total;
	while (so_far_pct >= **cutoff && **cutoff > 0) {
		printf("%9.5f%% : %9.3fus\n", **cutoff * 100, (double)end * 1000 * 1000 / g_tsc_rate);
		(*cutoff)++;
	}
}

static void
print_bucket(void *ctx, uint64_t start, uint64_t end, uint64_t count,
	     uint64_t total, uint64_t so_far)
{
	double so_far_pct;

	if (count == 0) {
		return;
	}

	so_far_pct = (double)so_far * 100 / total;
	printf("%9.3f - %9.3f: %9.4f%%  (%9ju)\n",
	       (double)start * 1000 * 1000 / g_tsc_rate,
	       (double)end * 1000 * 1000 / g_tsc_rate,
	       so_far_pct, count);
}

static void
print_performance(void)
{
	uint64_t total_io_completed, total_io_tsc;
	double io_per_second, mb_per_second, average_latency, min_latency, max_latency;
	double sum_ave_latency, min_latency_so_far, max_latency_so_far;
	double total_io_per_second, total_mb_per_second;
	int nofcli_count;
	struct worker_thread	*worker;
	struct nof_client_worker_ctx	*nofcli_ctx;
	uint32_t max_strlen;

	total_io_per_second = 0;
	total_mb_per_second = 0;
	total_io_completed = 0;
	total_io_tsc = 0;
	min_latency_so_far = (double)UINT64_MAX;
	max_latency_so_far = 0;
	nofcli_count = 0;

	max_strlen = 0;
	TAILQ_FOREACH(worker, &g_workers, link) {
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			max_strlen = spdk_max(strlen(nofcli_ctx->entry->name), max_strlen);
		}
	}

	printf("========================================================\n");
	printf("%*s\n", max_strlen + 60, "Latency(us)");
	printf("%-*s: %10s %10s %10s %10s %10s\n",
	       max_strlen + 13, "Device Information", "IOPS", "MiB/s", "Average", "min", "max");

	TAILQ_FOREACH(worker, &g_workers, link) {
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			if (nofcli_ctx->stats.io_completed != 0) {
				io_per_second = (double)nofcli_ctx->stats.io_completed * 1000 * 1000 / g_elapsed_time_in_usec;
				mb_per_second = io_per_second * g_io_size_bytes / (1024 * 1024);
				average_latency = ((double)nofcli_ctx->stats.total_tsc / nofcli_ctx->stats.io_completed) * 1000 * 1000 /
						  g_tsc_rate;
				min_latency = (double)nofcli_ctx->stats.min_tsc * 1000 * 1000 / g_tsc_rate;
				if (min_latency < min_latency_so_far) {
					min_latency_so_far = min_latency;
				}

				max_latency = (double)nofcli_ctx->stats.max_tsc * 1000 * 1000 / g_tsc_rate;
				if (max_latency > max_latency_so_far) {
					max_latency_so_far = max_latency;
				}

				printf("%-*.*s from core %2u: %10.2f %10.2f %10.2f %10.2f %10.2f\n",
				       max_strlen, max_strlen, nofcli_ctx->entry->name, worker->lcore,
				       io_per_second, mb_per_second,
				       average_latency, min_latency, max_latency);
				total_io_per_second += io_per_second;
				total_mb_per_second += mb_per_second;
				total_io_completed += nofcli_ctx->stats.io_completed;
				total_io_tsc += nofcli_ctx->stats.total_tsc;
				nofcli_count++;
			}
		}
	}

	if (nofcli_count != 0 && total_io_completed) {
		sum_ave_latency = ((double)total_io_tsc / total_io_completed) * 1000 * 1000 / g_tsc_rate;
		printf("========================================================\n");
		printf("%-*s: %10.2f %10.2f %10.2f %10.2f %10.2f\n",
		       max_strlen + 13, "Total", total_io_per_second, total_mb_per_second,
		       sum_ave_latency, min_latency_so_far, max_latency_so_far);
		printf("\n");
	}

	if (g_latency_sw_tracking_level == 0 || total_io_completed == 0) {
		return;
	}

	TAILQ_FOREACH(worker, &g_workers, link) {
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			const double *cutoff = g_latency_cutoffs;

			printf("Summary latency data for %-43.43s from core %u:\n", nofcli_ctx->entry->name, worker->lcore);
			printf("=================================================================================\n");

			spdk_histogram_data_iterate(nofcli_ctx->histogram, check_cutoff, &cutoff);

			printf("\n");
		}
	}

	if (g_latency_sw_tracking_level == 1) {
		return;
	}

	TAILQ_FOREACH(worker, &g_workers, link) {
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			printf("Latency histogram for %-43.43s from core %u:\n", nofcli_ctx->entry->name, worker->lcore);
			printf("==============================================================================\n");
			printf("       Range in us     Cumulative    IO count\n");

			spdk_histogram_data_iterate(nofcli_ctx->histogram, print_bucket, NULL);
			printf("\n");
		}
	}

}

static size_t
parse_next_key(const char **str, char *key, char *val, size_t key_buf_size,
	       size_t val_buf_size)
{
	const char *sep;
	const char *separator = ", \t\n";
	size_t key_len, val_len;

	*str += strspn(*str, separator);

	sep = strchr(*str, '=');
	if (!sep) {
		fprintf(stderr, "Key without '=' separator\n");
		return 0;
	}

	key_len = sep - *str;
	if (key_len >= key_buf_size) {
		fprintf(stderr, "Key length %zu is greater than maximum allowed %zu\n",
			key_len, key_buf_size - 1);
		return 0;
	}

	memcpy(key, *str, key_len);
	key[key_len] = '\0';

	*str += key_len + 1;	/* Skip key */
	val_len = strcspn(*str, separator);
	if (val_len == 0) {
		fprintf(stderr, "Key without value\n");
		return 0;
	}

	if (val_len >= val_buf_size) {
		fprintf(stderr, "Value length %zu is greater than maximum allowed %zu\n",
			val_len, val_buf_size - 1);
		return 0;
	}

	memcpy(val, *str, val_len);
	val[val_len] = '\0';

	*str += val_len;

	return val_len;
}

static int
parse_metadata(const char *metacfg_str)
{
	const char *str;
	size_t val_len;
	char key[32];
	char val[1024];

	if (metacfg_str == NULL) {
		return -EINVAL;
	}

	str = metacfg_str;

	while (*str != '\0') {
		val_len = parse_next_key(&str, key, val, sizeof(key), sizeof(val));
		if (val_len == 0) {
			fprintf(stderr, "Failed to parse metadata\n");
			return -EINVAL;
		}

		if (strcmp(key, "PRACT") == 0) {
			if (*val == '1') {
				g_metacfg_pract_flag = SPDK_NVME_IO_FLAGS_PRACT;
			}
		} else if (strcmp(key, "PRCHK") == 0) {
			if (strstr(val, "GUARD") != NULL) {
				g_metacfg_prchk_flags |= SPDK_NVME_IO_FLAGS_PRCHK_GUARD;
			}
			if (strstr(val, "REFTAG") != NULL) {
				g_metacfg_prchk_flags |= SPDK_NVME_IO_FLAGS_PRCHK_REFTAG;
			}
			if (strstr(val, "APPTAG") != NULL) {
				g_metacfg_prchk_flags |= SPDK_NVME_IO_FLAGS_PRCHK_APPTAG;
			}
		} else {
			fprintf(stderr, "Unknown key '%s'\n", key);
		}
	}

	return 0;
}

#define PERF_GETOPT_SHORT "a:b:c:d:e:ghi:lmo:q:r:k:s:t:w:z:A:C:DF:GHILM:NO:P:Q:RS:T:U:VZ:"

static const struct option g_perf_cmdline_opts[] = {
#define PERF_WARMUP_TIME	'a'
	{"warmup-time",			required_argument,	NULL, PERF_WARMUP_TIME},
#define PERF_ALLOWED_PCI_ADDR	'b'
	{"allowed-pci-addr",			required_argument,	NULL, PERF_ALLOWED_PCI_ADDR},
#define PERF_CORE_MASK	'c'
	{"core-mask",			required_argument,	NULL, PERF_CORE_MASK},
#define PERF_METADATA	'e'
	{"metadata",			required_argument,	NULL, PERF_METADATA},
#define PERF_MEM_SINGL_SEG	'g'
	{"mem-single-seg", no_argument, NULL, PERF_MEM_SINGL_SEG},
#define PERF_HELP		'h'
	{"help", no_argument, NULL, PERF_HELP},
#define PERF_SHMEM_GROUP_ID	'i'
	{"shmem-grp-id",			required_argument,	NULL, PERF_SHMEM_GROUP_ID},
#define PERF_ENABLE_SSD_LATENCY_TRACING	'l'
	{"enable-ssd-latency-tracking", no_argument, NULL, PERF_ENABLE_SSD_LATENCY_TRACING},
#define PERF_CPU_USAGE	'm'
	{"cpu-usage", no_argument, NULL, PERF_CPU_USAGE},
#define PERF_IO_SIZE	'o'
	{"io-size",			required_argument,	NULL, PERF_IO_SIZE},
#define PERF_IO_DEPTH	'q'
	{"io-depth",			required_argument,	NULL, PERF_IO_DEPTH},
#define PERF_TRANSPORT	'r'
	{"transport",			required_argument,	NULL, PERF_TRANSPORT},
#define PERF_KEEPALIVE	'k'
	{"keepalive",			required_argument,	NULL, PERF_KEEPALIVE},
#define PERF_HUGEMEM_SIZE	's'
	{"hugemem-size",			required_argument,	NULL, PERF_HUGEMEM_SIZE},
#define PERF_TIME	't'
	{"time",			required_argument,	NULL, PERF_TIME},
#define PERF_NUMBER_IOS	'd'
	{"number-ios",			required_argument,	NULL, PERF_NUMBER_IOS},
#define PERF_IO_PATTERN	'w'
	{"io-pattern",			required_argument,	NULL, PERF_IO_PATTERN},
#define PERF_DISABLE_ZCOPY	'z'
	{"disable-zcopy",			required_argument,	NULL, PERF_DISABLE_ZCOPY},
#define PERF_BUFFER_ALIGNMENT	'A'
	{"buffer-alignment",			required_argument,	NULL, PERF_BUFFER_ALIGNMENT},
#define PERF_DISABLE_SQ_CMB	'D'
	{"disable-sq-cmb",			no_argument,	NULL, PERF_DISABLE_SQ_CMB},
#define PERF_ZIPF		'F'
	{"zipf",				required_argument,	NULL, PERF_ZIPF},
#define PERF_ENABLE_DEBUG	'G'
	{"enable-debug",			no_argument,	NULL, PERF_ENABLE_DEBUG},
#define PERF_ENABLE_TCP_HDGST	'H'
	{"enable-tcp-hdgst",			no_argument,	NULL, PERF_ENABLE_TCP_HDGST},
#define PERF_ENABLE_TCP_DDGST	'I'
	{"enable-tcp-ddgst",			no_argument,	NULL, PERF_ENABLE_TCP_DDGST},
#define PERF_ENABLE_SW_LATENCY_TRACING	'L'
	{"enable-sw-latency-tracking", no_argument, NULL, PERF_ENABLE_SW_LATENCY_TRACING},
#define PERF_RW_MIXREAD	'M'
	{"rwmixread", required_argument, NULL, PERF_RW_MIXREAD},
#define PERF_NO_SHST_NOTIFICATION	'N'
	{"no-shst-notification", no_argument, NULL, PERF_NO_SHST_NOTIFICATION},
#define PERF_IO_UNIT_SIZE	'O'
	{"io-unit-size",			required_argument,	NULL, PERF_IO_UNIT_SIZE},
#define PERF_IO_QUEUES_PER_NS	'P'
	{"num-qpairs", required_argument, NULL, PERF_IO_QUEUES_PER_NS},
#define PERF_CONTINUE_ON_ERROR	'Q'
	{"continue-on-error",			required_argument,	NULL, PERF_CONTINUE_ON_ERROR},
#define PERF_ENABLE_URING	'R'
	{"enable-uring", no_argument, NULL, PERF_ENABLE_URING},
#define PERF_DEFAULT_SOCK_IMPL	'S'
	{"default-sock-impl", required_argument, NULL, PERF_DEFAULT_SOCK_IMPL},
#define PERF_LOG_FLAG	'T'
	{"logflag", required_argument, NULL, PERF_LOG_FLAG},
#define PERF_NUM_UNUSED_IO_QPAIRS	'U'
	{"num-unused-qpairs", required_argument, NULL, PERF_NUM_UNUSED_IO_QPAIRS},
#define PERF_ENABLE_VMD	'V'
	{"enable-vmd", no_argument, NULL, PERF_ENABLE_VMD},
#define PERF_ENABLE_ZCOPY	'Z'
	{"enable-zcopy",			required_argument,	NULL, PERF_ENABLE_ZCOPY},
#define PERF_TRANSPORT_STATISTICS	257
	{"transport-stats", no_argument, NULL, PERF_TRANSPORT_STATISTICS},
#define PERF_IOVA_MODE		258
	{"iova-mode", required_argument, NULL, PERF_IOVA_MODE},
#define PERF_IO_QUEUE_SIZE	259
	{"io-queue-size", required_argument, NULL, PERF_IO_QUEUE_SIZE},
#define PERF_DISABLE_KTLS	260
	{"disable-ktls", no_argument, NULL, PERF_DISABLE_KTLS},
#define PERF_ENABLE_KTLS	261
	{"enable-ktls", no_argument, NULL, PERF_ENABLE_KTLS},
#define PERF_TLS_VERSION	262
	{"tls-version", required_argument, NULL, PERF_TLS_VERSION},
#define PERF_PSK_PATH		263
	{"psk-path", required_argument, NULL, PERF_PSK_PATH},
#define PERF_PSK_IDENTITY	264
	{"psk-identity ", required_argument, NULL, PERF_PSK_IDENTITY},
#define PERF_ZEROCOPY_THRESHOLD		265
	{"zerocopy-threshold", required_argument, NULL, PERF_ZEROCOPY_THRESHOLD},
#define PERF_SOCK_IMPL		266
	{"zerocopy-threshold-sock-impl", required_argument, NULL, PERF_SOCK_IMPL},
#define PERF_TRANSPORT_TOS		267
	{"transport-tos", required_argument, NULL, PERF_TRANSPORT_TOS},
#define PERF_RDMA_SRQ_SIZE	268
	{"rdma-srq-size", required_argument, NULL, PERF_RDMA_SRQ_SIZE},
#define PERF_USE_EVERY_CORE	269
	{"use-every-core", no_argument, NULL, PERF_USE_EVERY_CORE},
#define PERF_NO_HUGE		270
	{"no-huge", no_argument, NULL, PERF_NO_HUGE},
	/* Should be the last element */
	{0, 0, 0, 0}
};

static int
parse_args(int argc, char **argv, struct spdk_env_opts *env_opts)
{
	int op, long_idx;
	long int val;
	uint64_t val_u64;
	int rc;
	char *endptr;
	bool ssl_used = false;
	const char *sock_impl = "posix";

	while ((op = getopt_long(argc, argv, PERF_GETOPT_SHORT, g_perf_cmdline_opts, &long_idx)) != -1) {
		switch (op) {
		case PERF_WARMUP_TIME:
		case PERF_SHMEM_GROUP_ID:
		case PERF_IO_QUEUES_PER_NS:
		case PERF_IO_DEPTH:
		case PERF_KEEPALIVE:
		case PERF_TIME:
		case PERF_RW_MIXREAD:
		case PERF_NUM_UNUSED_IO_QPAIRS:
		case PERF_CONTINUE_ON_ERROR:
		case PERF_IO_QUEUE_SIZE:
		case PERF_RDMA_SRQ_SIZE:
			val = spdk_strtol(optarg, 10);
			if (val < 0) {
				fprintf(stderr, "Converting a string to integer failed\n");
				return val;
			}
			switch (op) {
			case PERF_WARMUP_TIME:
				g_warmup_time_in_sec = val;
				break;
			case PERF_SHMEM_GROUP_ID:
				env_opts->shm_id = val;
				break;
			case PERF_IO_QUEUES_PER_NS:
				g_nr_io_queues_per_ns = val;
				break;
			case PERF_IO_DEPTH:
				g_queue_depth = val;
				break;
			case PERF_KEEPALIVE:
				g_keep_alive_timeout_in_ms = val;
				break;
			case PERF_TIME:
				g_time_in_sec = val;
				break;
			case PERF_RW_MIXREAD:
				g_rw_percentage = val;
				g_mix_specified = true;
				break;
			case PERF_CONTINUE_ON_ERROR:
				g_quiet_count = val;
				g_continue_on_error = true;
				break;
			case PERF_NUM_UNUSED_IO_QPAIRS:
				g_nr_unused_io_queues = val;
				break;
			case PERF_IO_QUEUE_SIZE:
				g_io_queue_size = val;
				break;
			case PERF_RDMA_SRQ_SIZE:
				g_rdma_srq_size = val;
				break;
			}
			break;
		case PERF_IO_SIZE:
		case PERF_IO_UNIT_SIZE:
		case PERF_ZEROCOPY_THRESHOLD:
		case PERF_BUFFER_ALIGNMENT:
		case PERF_HUGEMEM_SIZE:
		case PERF_NUMBER_IOS:
			rc = spdk_parse_capacity(optarg, &val_u64, NULL);
			if (rc != 0) {
				fprintf(stderr, "Converting a string to integer failed\n");
				return 1;
			}
			switch (op) {
			case PERF_IO_SIZE:
				g_io_size_bytes = (uint32_t)val_u64;
				break;
			case PERF_IO_UNIT_SIZE:
				g_io_unit_size = (uint32_t)val_u64;
				break;
			case PERF_ZEROCOPY_THRESHOLD:
				g_sock_zcopy_threshold = (uint32_t)val_u64;
				break;
			case PERF_BUFFER_ALIGNMENT:
				g_io_align = (uint32_t)val_u64;
				if (!spdk_u32_is_pow2(g_io_align) || g_io_align < SPDK_CACHE_LINE_SIZE) {
					fprintf(stderr, "Wrong alignment %u. Must be power of 2 and not less than cache lize (%u)\n",
						g_io_align, SPDK_CACHE_LINE_SIZE);
					usage(argv[0]);
					return 1;
				}
				g_io_align_specified = true;
				break;
			case PERF_HUGEMEM_SIZE:
				env_opts->mem_size = (int)val_u64;
				break;
			case PERF_NUMBER_IOS:
				g_number_ios = val_u64;
				break;
			}
			break;
		case PERF_ZIPF:
			errno = 0;
			g_zipf_theta = strtod(optarg, &endptr);
			if (errno || optarg == endptr || g_zipf_theta < 0) {
				fprintf(stderr, "Illegal zipf theta value %s\n", optarg);
				return 1;
			}
			break;
		case PERF_ALLOWED_PCI_ADDR:
      // deleted
			break;
		case PERF_CORE_MASK:
			env_opts->core_mask = optarg;
			break;
		case PERF_METADATA:
			if (parse_metadata(optarg)) {
				usage(argv[0]);
				return 1;
			}
			break;
		case PERF_MEM_SINGL_SEG:
			env_opts->hugepage_single_segments = true;
			break;
		case PERF_ENABLE_SSD_LATENCY_TRACING:
			// deleted
			break;
		case PERF_CPU_USAGE:
			g_monitor_perf_cores = true;
			break;
		case PERF_TRANSPORT:
      		g_transport_s = string(optarg);
			break;
		case PERF_IO_PATTERN:
			g_workload_type = optarg;
			break;
		case PERF_DISABLE_SQ_CMB:
			g_disable_sq_cmb = 1;
			break;
		case PERF_ENABLE_DEBUG:
#ifndef DEBUG
			fprintf(stderr, "%s must be configured with --enable-debug for -G flag\n",
				argv[0]);
			usage(argv[0]);
			return 1;
#else
			spdk_log_set_flag("nvme");
			spdk_log_set_print_level(SPDK_LOG_DEBUG);
			break;
#endif
		case PERF_ENABLE_TCP_HDGST:
			g_header_digest = 1;
			break;
		case PERF_ENABLE_TCP_DDGST:
			g_data_digest = 1;
			break;
		case PERF_ENABLE_SW_LATENCY_TRACING:
			g_latency_sw_tracking_level++;
			break;
		case PERF_NO_SHST_NOTIFICATION:
			g_no_shn_notification = true;
			break;
		case PERF_ENABLE_URING:
			break;
		case PERF_LOG_FLAG:
			rc = spdk_log_set_flag(optarg);
			if (rc < 0) {
				fprintf(stderr, "unknown flag\n");
				usage(argv[0]);
				exit(EXIT_FAILURE);
			}
#ifdef DEBUG
			spdk_log_set_print_level(SPDK_LOG_DEBUG);
#endif
			break;
		case PERF_ENABLE_VMD:
			g_vmd = true;
			break;
		case PERF_DISABLE_KTLS:
			ssl_used = true;
			perf_set_sock_opts("ssl", "ktls", 0, NULL);
			break;
		case PERF_ENABLE_KTLS:
			ssl_used = true;
			perf_set_sock_opts("ssl", "ktls", 1, NULL);
			break;
		case PERF_TLS_VERSION:
			ssl_used = true;
			val = spdk_strtol(optarg, 10);
			if (val < 0) {
				fprintf(stderr, "Illegal tls version value %s\n", optarg);
				return val;
			}
			perf_set_sock_opts("ssl", "tls_version", val, NULL);
			break;
		case PERF_PSK_PATH:
			ssl_used = true;
			perf_set_sock_opts("ssl", "psk_path", 0, optarg);
			break;
		case PERF_PSK_IDENTITY:
			ssl_used = true;
			perf_set_sock_opts("ssl", "psk_identity", 0, optarg);
			break;
		case PERF_DISABLE_ZCOPY:
			perf_set_sock_opts(optarg, "enable_zerocopy_send_client", 0, NULL);
			break;
		case PERF_ENABLE_ZCOPY:
			perf_set_sock_opts(optarg, "enable_zerocopy_send_client", 1, NULL);
			break;
		case PERF_USE_EVERY_CORE:
			g_use_every_core = true;
			break;
		case PERF_DEFAULT_SOCK_IMPL:
			sock_impl = optarg;
			rc = spdk_sock_set_default_impl(optarg);
			if (rc) {
				fprintf(stderr, "Failed to set sock impl %s, err %d (%s)\n", optarg, errno, strerror(errno));
				return 1;
			}
			break;
		case PERF_TRANSPORT_STATISTICS:
			g_dump_transport_stats = true;
			break;
		case PERF_IOVA_MODE:
			env_opts->iova_mode = optarg;
			break;
		case PERF_SOCK_IMPL:
			g_sock_threshold_impl = optarg;
			break;
		case PERF_TRANSPORT_TOS:
			val = spdk_strtol(optarg, 10);
			if (val < 0) {
				fprintf(stderr, "Invalid TOS value\n");
				return 1;
			}
			g_transport_tos = val;
			break;
		case PERF_NO_HUGE:
			env_opts->no_huge = true;
			break;
		case PERF_HELP:
			usage(argv[0]);
			return HELP_RETURN_CODE;

		default:
			usage(argv[0]);
			return 1;
		}
	}

	if (!g_nr_io_queues_per_ns) {
		usage(argv[0]);
		return 1;
	}

	if (!g_queue_depth) {
		fprintf(stderr, "missing -q (--io-depth) operand\n");
		usage(argv[0]);
		return 1;
	}
	if (!g_io_size_bytes) {
		fprintf(stderr, "missing -o (--io-size) operand\n");
		usage(argv[0]);
		return 1;
	}
	if (!g_io_unit_size || g_io_unit_size % 4) {
		fprintf(stderr, "io unit size can not be 0 or non 4-byte aligned\n");
		return 1;
	}
	if (!g_workload_type) {
		fprintf(stderr, "missing -w (--io-pattern) operand\n");
		usage(argv[0]);
		return 1;
	}
	if (!g_time_in_sec) {
		fprintf(stderr, "missing -t (--time) operand\n");
		usage(argv[0]);
		return 1;
	}
	if (!g_quiet_count) {
		fprintf(stderr, "-Q (--continue-on-error) value must be greater than 0\n");
		usage(argv[0]);
		return 1;
	}

	if (strncmp(g_workload_type, "rand", 4) == 0) {
		g_is_random = 1;
		g_workload_type = &g_workload_type[4];
	}

	if (ssl_used && strncmp(sock_impl, "ssl", 3) != 0) {
		fprintf(stderr, "sock impl is not SSL but tried to use one of the SSL only options\n");
		usage(argv[0]);
		return 1;
	}


	if (strcmp(g_workload_type, "read") == 0 || strcmp(g_workload_type, "write") == 0) {
		g_rw_percentage = strcmp(g_workload_type, "read") == 0 ? 100 : 0;
		if (g_mix_specified) {
			fprintf(stderr, "Ignoring -M (--rwmixread) option... Please use -M option"
				" only when using rw or randrw.\n");
		}
	} else if (strcmp(g_workload_type, "rw") == 0) {
		if (g_rw_percentage < 0 || g_rw_percentage > 100) {
			fprintf(stderr,
				"-M (--rwmixread) must be specified to value from 0 to 100 "
				"for rw or randrw.\n");
			return 1;
		}
	} else {
		fprintf(stderr,
			"-w (--io-pattern) io pattern type must be one of\n"
			"(read, write, randread, randwrite, rw, randrw)\n");
		return 1;
	}

	if (g_sock_zcopy_threshold > 0) {
		if (!g_sock_threshold_impl) {
			fprintf(stderr,
				"--zerocopy-threshold must be set with sock implementation specified(--zerocopy-threshold-sock-impl <impl>)\n");
			return 1;
		}

		perf_set_sock_opts(g_sock_threshold_impl, "zerocopy_threshold", g_sock_zcopy_threshold, NULL);
	}

	if (g_number_ios && g_warmup_time_in_sec) {
		fprintf(stderr, "-d (--number-ios) with -a (--warmup-time) is not supported\n");
		return 1;
	}

	if (g_number_ios && g_number_ios < g_queue_depth) {
		fprintf(stderr, "-d (--number-ios) less than -q (--io-depth) is not supported\n");
		return 1;
	}

	if (g_rdma_srq_size != 0) {
		struct spdk_nvme_transport_opts opts;

		spdk_nvme_transport_get_opts(&opts, sizeof(opts));
		opts.rdma_srq_size = g_rdma_srq_size;

		rc = spdk_nvme_transport_set_opts(&opts, sizeof(opts));
		if (rc != 0) {
			fprintf(stderr, "Failed to set NVMe transport options.\n");
			return 1;
		}
	}

	g_file_optind = optind;

	return 0;
}

static int
register_nof_initiator(node_id_t whoami)
{
	g_nof_initiator = NoFInitiator::get_instance();
  int rc = g_nof_initiator->init(whoami, false); // do not init dpdk
  if (rc < 0) {
    fprintf(stderr, "Unable to init nof initiator\n");
    return rc;
  }
	return 0;
}

static int
register_workers(void)
{
	uint32_t i;
	struct worker_thread *worker;
  // allocate worker for every core
	SPDK_ENV_FOREACH_CORE(i) {
		worker = new struct worker_thread;
		if (worker == NULL) {
			fprintf(stderr, "Unable to allocate worker\n");
			return -1;
		}
		TAILQ_INIT(&worker->nofcli_ctx);
		worker->lcore = i;
		TAILQ_INSERT_TAIL(&g_workers, worker, link);
		g_num_workers++;
	}
	return 0;
}

static void
unregister_workers(void)
{
	struct worker_thread *worker, *tmp_worker;
	struct nof_client_worker_ctx *nofcli_ctx, *tmp_nofcli_ctx;

	TAILQ_FOREACH_SAFE(worker, &g_workers, link, tmp_worker) {
		TAILQ_REMOVE(&g_workers, worker, link);

		TAILQ_FOREACH_SAFE(nofcli_ctx, &worker->nofcli_ctx, link, tmp_nofcli_ctx) {
			TAILQ_REMOVE(&worker->nofcli_ctx, nofcli_ctx, link);
			spdk_histogram_data_free(nofcli_ctx->histogram);
			delete nofcli_ctx;
		}

		delete worker;
	}
}

static int
register_nof_client(node_id_t whoami)
{
	struct nof_client_entry *entry;

  NoFClient* nofcli = new NoFClient(whoami);

	entry = new struct nof_client_entry;  
	entry->nofcli = nofcli;
	entry->block_size = g_nof_initiator->get_block_size();
	entry->io_size_blocks = g_io_size_bytes/entry->block_size;
	entry->size_in_ios = g_nof_initiator->get_ns_size()/10/g_io_size_bytes; // Limit LBA range

	if (g_is_random) {
		entry->seed = rand();
		if (g_zipf_theta > 0) {
			entry->zipf = spdk_zipf_create(entry->size_in_ios, g_zipf_theta, 0);
		}
	}
	if (g_io_size_bytes % entry->block_size != 0) {
		printf("Error: IO size %u (-o) is not a multiple of block size %u.", g_io_size_bytes, entry->block_size);
		g_warn = true;
		spdk_zipf_free(&entry->zipf);
		delete entry;
		exit(0);
	}
	g_num_nofcli = 1;
	TAILQ_INSERT_TAIL(&g_client, entry, link);
	return 0;
}

static void
unregister_nof_client(void)
{
	struct nof_client_entry *entry, *tmp;
	TAILQ_FOREACH_SAFE(entry, &g_client, link, tmp) {
		TAILQ_REMOVE(&g_client, entry, link);
    	spdk_zipf_free(&entry->zipf);
		delete entry->nofcli;
		delete entry;
	}
}

static int
allocate_nof_client_worker(nof_client_entry *entry, struct worker_thread *worker)
{
	struct nof_client_worker_ctx *nofcli_ctx;

	nofcli_ctx = new struct nof_client_worker_ctx;
	if (!nofcli_ctx) {
		return -1;
	}
	printf("Associating NoF Client with lcore %d\n", worker->lcore);
	nofcli_ctx->stats.min_tsc = UINT64_MAX;
	nofcli_ctx->entry = entry;
	nofcli_ctx->histogram = spdk_histogram_data_alloc();
	TAILQ_INSERT_TAIL(&worker->nofcli_ctx, nofcli_ctx, link);

	return 0;
}

static int
associate_workers_with_nof_client(void)
{
	nof_client_entry		*entry = TAILQ_FIRST(&g_client);
	struct worker_thread	*worker = TAILQ_FIRST(&g_workers);
	int			i, count;

	if (g_use_every_core) {
		TAILQ_FOREACH(worker, &g_workers, link) {
			TAILQ_FOREACH(entry, &g_client, link) {
				if (allocate_nof_client_worker(entry, worker) != 0) {
					return -1;
				}
			}
		}
		return 0;
	}

	count = g_num_nofcli > g_num_workers ? g_num_nofcli : g_num_workers;

	for (i = 0; i < count; i++) {
		if (entry == NULL) {
			break;
		}
		if (allocate_nof_client_worker(entry, worker) != 0) {
			return -1;
		}
		worker = TAILQ_NEXT(worker, link);
		if (worker == NULL) {
			worker = TAILQ_FIRST(&g_workers);
		}
		entry = TAILQ_NEXT(entry, link);
		if (entry == NULL) {
			entry = TAILQ_FIRST(&g_client);
		}
	}

	return 0;
}

static void
sig_handler(int signo)
{
	g_exit = true;
}

static int
setup_sig_handlers(void)
{
	struct sigaction sigact = {};
	int rc;

	sigemptyset(&sigact.sa_mask);
	sigact.sa_handler = sig_handler;
	rc = sigaction(SIGINT, &sigact, NULL);
	if (rc < 0) {
		fprintf(stderr, "sigaction(SIGINT) failed, errno %d (%s)\n", errno, strerror(errno));
		return -1;
	}

	rc = sigaction(SIGTERM, &sigact, NULL);
	if (rc < 0) {
		fprintf(stderr, "sigaction(SIGTERM) failed, errno %d (%s)\n", errno, strerror(errno));
		return -1;
	}

	return 0;
}

int
main(int argc, char **argv)
{
	int rc;
	struct worker_thread *worker, *main_worker;
	struct nof_client_worker_ctx *nofcli_ctx;
	struct spdk_env_opts opts;
	pthread_t thread_id = 0;

	srand(getpid());

	spdk_env_opts_init(&opts);
	opts.name = "perf";
	opts.pci_allowed = g_allowed_pci_addr;
	rc = parse_args(argc, argv, &opts);
	if (rc != 0 || rc == HELP_RETURN_CODE) {
		free(g_psk);
		if (rc == HELP_RETURN_CODE) {
			return 0;
		}

		return rc;
	}
	rc = pthread_mutex_init(&g_stats_mutex, NULL);
	if (rc != 0) {
		fprintf(stderr, "Failed to init mutex\n");
		free(g_psk);
		return -1;
	}
	if (spdk_env_init(&opts) < 0) {
		fprintf(stderr, "Unable to initialize SPDK env\n");
		pthread_mutex_destroy(&g_stats_mutex);
		free(g_psk);
		return -1;
	}

	rc = setup_sig_handlers();
	if (rc != 0) {
		rc = -1;
		goto cleanup;
	}

	g_tsc_rate = spdk_get_ticks_hz();

	if (register_workers() != 0) {
		fprintf(stderr, "Unable to register workers\n");
		rc = -1;
		goto cleanup;
	}
	if (register_nof_initiator(0) != 0) {
		fprintf(stderr, "Unable to initialize nof initiator\n");
		rc = -1;
		goto cleanup;
	}
	if (register_nof_client(0) != 0) {
		fprintf(stderr, "Unable to initialize nof client\n");
		rc = -1;
		goto cleanup;
	}

	if (g_warn) {
		printf("WARNING: Some requested NVMe devices were skipped\n");
	}
	if (g_num_nofcli == 0) {
		fprintf(stderr, "No valid NoF Client\n");
		goto cleanup;
	}
	if (g_num_workers > 1 && g_quiet_count > 1) {
		fprintf(stderr, "Error message rate-limiting enabled across multiple threads.\n");
		fprintf(stderr, "Error suppression count may not be exact.\n");
	}

	if (associate_workers_with_nof_client() != 0) {
		rc = -1;
		goto cleanup;
	}

	rc = pthread_barrier_init(&g_worker_start_barrier, NULL, g_num_workers);
	if (rc != 0) {
		fprintf(stderr, "Unable to initialize thread start barrier\n");
		goto cleanup;
	}

	printf("Initialization complete. Launching workers.\n");

	g_main_core = spdk_env_get_current_core();
	main_worker = NULL;
	TAILQ_FOREACH(worker, &g_workers, link) {
		if (worker->lcore != g_main_core) {
			spdk_env_thread_launch_pinned(worker->lcore, work_fn, worker);
		} else {
			assert(main_worker == NULL);
			main_worker = worker;
		}
	}

	assert(main_worker != NULL);
	work_fn(main_worker);

	spdk_env_thread_wait_all();

	print_performance();

	pthread_barrier_destroy(&g_worker_start_barrier);

	TAILQ_FOREACH(worker, &g_workers, link) {
		if (rc != 0) {
			break;
		}
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			if (nofcli_ctx->status != 0) {
				rc = nofcli_ctx->status;
				break;
			}
		}
	}
	if (rc != 0) {
		fprintf(stderr, "%s: errors occurred\n", argv[0]);
	}
	fflush(stdout);
	fflush(stderr);
	std::_Exit(rc);

cleanup:
	fflush(stdout);

	if (thread_id && pthread_cancel(thread_id) == 0) {
		pthread_join(thread_id, NULL);
	}

	/* Collect errors from all workers and NoF Client */
	TAILQ_FOREACH(worker, &g_workers, link) {
		if (rc != 0) {
			break;
		}
		TAILQ_FOREACH(nofcli_ctx, &worker->nofcli_ctx, link) {
			if (nofcli_ctx->status != 0) {
				rc = nofcli_ctx->status;
				break;
			}
		}
	}

	unregister_nof_client();
	unregister_workers();

	spdk_env_fini();

	free(g_psk);

	pthread_mutex_destroy(&g_stats_mutex);

	if (rc != 0) {
		fprintf(stderr, "%s: errors occurred\n", argv[0]);
	}
	return rc;
}
