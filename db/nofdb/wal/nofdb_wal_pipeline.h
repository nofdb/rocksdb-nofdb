#ifndef NOFDB_WAL_PIPELINE_H
#define NOFDB_WAL_PIPELINE_H

#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "db/nofdb/foreground/nofdb_foreground_record.h"
#include "db/nofdb/io/nof_client.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

class NoFDBWAL;
class NoFDBWALAppendTicket;

class NoFDBWALPipelineState {
public:
  NoFDBWALPipelineState(uint64_t thread_num, uint64_t wal_block_size,
                        uint64_t slot_size, uint32_t slot_count,
                        uint32_t poll_budget, NoFClient* nof_client);
  ~NoFDBWALPipelineState();

  NoFDBWALPipelineState(const NoFDBWALPipelineState&) = delete;
  NoFDBWALPipelineState& operator=(const NoFDBWALPipelineState&) = delete;

  Status Submit(NoFDBWAL* wal, const Slice& data, uint64_t thread_id,
                uint64_t sequence_nr, uint32_t wal_version,
                NoFDBWALAppendTicket* public_ticket);
  Status SubmitPut(NoFDBWAL* wal, const Slice& key, const Slice& value,
                   uint64_t thread_id, uint64_t sequence_nr,
                   uint32_t wal_version,
                   NoFDBWALAppendTicket* public_ticket);
  Status SubmitPutBatch(NoFDBWAL* wal, const NoFDBPutRecord* records,
                        uint32_t record_count, uint64_t thread_id,
                        uint32_t wal_version,
                        NoFDBWALAppendTicket* public_ticket);
  Status Check(NoFDBWALAppendTicket* public_ticket, bool* durable);
  Status Wait(NoFDBWALAppendTicket* public_ticket);
  void Reap(NoFDBWALAppendTicket* public_ticket);
  uint32_t Poll(uint64_t thread_id, uint32_t budget);

private:
  enum class SlotState {
    Free,
    Encoding,
    Submitted,
  };

  enum class TicketState {
    Free,
    Encoding,
    Submitted,
    Persisted,
    Durable,
    Failed,
    Reapable,
  };

  struct Slot {
    void* buffer = nullptr;
    uint64_t capacity = 0;
    uint64_t logical_len = 0;
    uint64_t aligned_len = 0;
    uint32_t pool_index = 0;
    SlotState state = SlotState::Free;
  };

  struct Ticket {
    TicketState state = TicketState::Free;
    uint64_t ticket_id = 0;
    uint32_t pool_index = 0;
    uint64_t thread_id = 0;
    uint64_t sequence_nr = 0;
    uint64_t reserved_offset = 0;
    uint64_t logical_len = 0;
    uint64_t aligned_len = 0;
    Slot* slot = nullptr;
    NoFSubmitCheckOp nof_op;
    NoFIOHandle nof_handle;
    Status status;
    bool in_frontier_queue = false;
  };

  struct ThreadState {
    bool initialized = false;
    bool local_io_prepared = false;
    bool owner_thread_set = false;
    bool frontier_poisoned = false;
    std::thread::id owner_thread;
    std::vector<Slot> slots;
    std::vector<Ticket> tickets;
    std::vector<uint32_t> free_slots;
    std::vector<uint32_t> free_tickets;
    std::vector<Ticket*> submitted_tickets;
    std::deque<Ticket*> frontier_queue;
    uint64_t next_ticket_id = 1;
    uint64_t durable_ticket_id = 0;
    uint64_t durable_head_offset = 0;
    Status frontier_status;
  };

  ThreadState* GetThreadState(uint64_t thread_id);
  Status InitThreadState(ThreadState* state);
  Status ValidateThreadOwner(ThreadState* state);
  Slot* AcquireSlot(ThreadState* state);
  Ticket* AcquireTicket(ThreadState* state);
  Status SubmitRecord(NoFDBWAL* wal, const Slice* data, const Slice* key,
                      const Slice* value, const NoFDBPutRecord* records,
                      uint32_t record_count, uint64_t thread_id,
                      uint64_t sequence_nr, uint32_t wal_version,
                      NoFDBWALAppendTicket* public_ticket);
  Status EncodeRecord(Slot* slot, const Slice& data, uint64_t sequence_nr,
                      uint32_t wal_version);
  Status EncodePutRecord(Slot* slot, const Slice& key, const Slice& value,
                         uint64_t sequence_nr, uint32_t wal_version);
  Status EncodePutBatchRecord(Slot* slot, const NoFDBPutRecord* records,
                              uint32_t record_count, uint32_t wal_version);
  uint64_t Align(uint64_t size) const;
  bool IsReadyToAck(const Ticket* ticket) const;
  void ReleaseTicket(Ticket* ticket);
  void MarkCompleted(Ticket* ticket, NoFIOCompletionStatus completion);
  void AdvanceDurableFrontier(ThreadState* state);
  void RemoveFromFrontierQueue(ThreadState* state, Ticket* ticket);

  uint64_t thread_num_;
  uint64_t wal_block_size_;
  uint64_t slot_size_;
  uint32_t slot_count_;
  uint32_t poll_budget_;
  NoFClient* nof_client_;
  std::mutex init_mu_;
  std::vector<std::unique_ptr<ThreadState>> threads_;
};

}  // namespace ROCKSDB_NAMESPACE

#endif  // NOFDB_WAL_PIPELINE_H
