#include "nof_circle_log.h"

namespace ROCKSDB_NAMESPACE {

namespace NOF_LOG_NAMESPACE{

NOFCircleLog::NOFCircleLog(NoFClient* nof_client, const DeviceInfo& info, const uint64_t min_lba,
                           const uint64_t max_lba)
            : NOFLog(nof_client, info, min_lba, max_lba),
              _block_range(_max_lba - _min_lba),
              _space_left(_block_range * _lba_size), _write_head(_min_lba), _write_tail(_min_lba){}

NOFCircleLog::~NOFCircleLog() {}

NOFLOGStatus NOFCircleLog::Append(const NOFLogBuffer& buffer, size_t addr,
                                  size_t size, uint64_t* lbas, bool alligned) {
    NOFLOGStatus status;
    if(nof_log_unlikely(!SpaceLeft(size, alligned))){
        if(lbas != nullptr){
            *lbas = 0;
        }
        NOFDB_LOG_ERROR("NOFAppendLog: No space to store data\n");
        return NOFLOGStatus::IOError;
    }

    uint64_t alligned_size = AllignSize(size, alligned);
    uint64_t write_lbas = alligned_size / _lba_size;
    uint64_t write_head_before = _write_head;
    if(write_head_before + write_lbas > _max_lba && _write_tail > _min_lba){
        uint64_t first_phase_size = (_max_lba - write_head_before) * _lba_size;
        status = FlushBuffer(&_write_head, buffer, addr, first_phase_size, false, true);
        if(nof_log_unlikely(status != NOFLOGStatus::Success)){
            NOFDB_LOG_ERROR("NOF: Circular log: Append (buffered) wraparound (end->begin): Failed\n");
            return status;
        }
        _write_head = _min_lba;
        status = FlushBuffer(&_write_head, buffer, addr + first_phase_size, size - first_phase_size, false, true);
        if(nof_log_unlikely(status != NOFLOGStatus::Success)){
            NOFDB_LOG_ERROR("NOF: Circular log: Append (buffered) wraparound (begin): Failed\n");
            return status;
        }
    }else{
        status = FlushBuffer(&_write_head, buffer, addr, size, alligned, true);
        if(nof_log_unlikely(status != NOFLOGStatus::Success)){
            NOFDB_LOG_ERROR("NOF: Circular log: Append (buffered): Failed\n");
            return status;
        }
    }
    if (_write_head == _max_lba) {
        _write_head = _min_lba;
    }
    if(lbas != nullptr){
        *lbas = write_lbas;;
    }
    _space_left = _space_left - write_lbas * _lba_size;
    return status;
}

NOFLOGStatus NOFCircleLog::Read(uint64_t lba, NOFLogBuffer* buffer, size_t addr,
                                size_t size, bool alligned) {
    NOFLOGStatus status;
    uint64_t alligned_size = AllignSize(size, alligned);
    uint64_t lba_nums = alligned_size / _lba_size;
    if(nof_log_unlikely(!IsValidReadAddr(lba, lba_nums))){
        NOFDB_LOG_ERROR("NOFLog: can't read the address out of range\n");
        return NOFLOGStatus::InvalidArguments;
    }
    if(_write_head < _write_tail && lba + lba_nums > _max_lba){
        uint64_t first_phase_size = (_max_lba - lba) * _lba_size;
        status = ReadToBuffer(lba, buffer, addr, first_phase_size, false);
        if(nof_log_unlikely(status != NOFLOGStatus::Success)){
            NOFDB_LOG_ERROR("NOF: Circular log: Read (buffered) wraparound (end->begin): Failed\n");
            return status;
        }
        status = ReadToBuffer(_min_lba, buffer, addr + first_phase_size, size - first_phase_size, false);
        return status;
    }else{
        status = ReadToBuffer(lba, buffer, addr, size, alligned);
        return status;
    }
}

NOFLOGStatus NOFCircleLog::ReadAllForce(std::string& out){
    NOFLOGStatus status = NOFLOGStatus::Success;
    size_t size_needed = (GetLbaMax() - GetLbaMin()) * _lba_size;
    if(nof_log_unlikely(size_needed == 0)){
      NOFDB_LOG_ERROR("NOFLog: can't read empty log\n");
      return NOFLOGStatus::InvalidArguments;
    }
    char* data = new char[size_needed + 1];
    status = DirectRead(GetLbaMin(), data, size_needed, true);
    if(nof_log_unlikely(status != NOFLOGStatus::Success)){
      NOFDB_LOG_ERROR("NOFLog: readall fail\n");
      return status;
    }
    out.append(data, size_needed);
    delete[] data;
    return status;
}

bool NOFCircleLog::IsValidReadAddr(uint64_t lba, uint64_t lba_nums) {
    uint64_t write_head = GetWriteHead();
    uint64_t write_tail = GetWriteTail();
    if(write_head >= write_tail){
        if(nof_log_likely(lba >= write_tail && lba < write_head && lba + lba_nums > write_tail && lba + lba_nums <= write_head)){
            return true;
        }
    }else{
        uint64_t circle_tail = (lba + lba_nums) % _max_lba + _min_lba;
        if(nof_log_likely(lba >= write_tail && (circle_tail <= write_head || lba + lba_nums <= _max_lba) || lba < write_head && lba + lba_nums <= write_head)){
            return true;
        }
    }
    NOFDB_LOG_ERROR("Addr out of range: lba %lu; lba_nums %lu; write_head %lu; write_tail %lu\n", lba, lba_nums, write_head, write_tail);
    return false;
}

bool NOFCircleLog::IsValidWriteAddr(uint64_t lba, uint64_t lba_nums) {
    uint64_t write_head = GetWriteHead();
    uint64_t write_tail = GetWriteTail();
    if(write_head >= write_tail){
        uint64_t circle_tail = (lba + lba_nums) % _max_lba + _min_lba;
        if(nof_log_likely(lba >= write_head && (circle_tail <= write_tail || lba + lba_nums <= _max_lba) || lba < write_tail && lba + lba_nums <= write_tail)){
            return true;
        }
    }else{
        if(nof_log_likely(lba >= write_head && lba < write_tail && lba + lba_nums > write_head && lba + lba_nums <= write_tail)){
            return true;
        }
    }
    NOFDB_LOG_ERROR("Addr out of range: lba %lu; lba_nums %lu; write_head %lu; write_tail %lu\n", lba, lba_nums, write_head, write_tail);
    return false;
}

bool NOFCircleLog::SpaceLeft(const size_t size, bool alligned){
  uint64_t alligned_size = AllignSize(size, alligned);
  return alligned_size <= _space_left;
}

void NOFCircleLog::RecalculateSpaceLeft(){
    uint64_t space;
    if (_write_head >= _write_tail) {
      uint64_t space_end = _max_lba - _write_head;
      uint64_t space_begin = _write_tail - _min_lba;
      space = space_begin + space_end;
    } else {
        space = _write_tail - _write_head;
    }
    _space_left = space * _lba_size;
}

NOFLOGStatus NOFCircleLog::ConsumeTail(uint64_t begin_lba, uint64_t end_lba){
    if(nof_log_unlikely(begin_lba != _write_tail || end_lba < _min_lba)){
        return NOFLOGStatus::InvalidArguments;
    }
    if(!IsValidReadAddr(begin_lba, end_lba - begin_lba)){
        return NOFLOGStatus::InvalidArguments;
    }
    if(end_lba >= _max_lba){
        _write_tail = end_lba % _max_lba + _min_lba;
    }else{
        _write_tail = end_lba;
    }
    RecalculateSpaceLeft();
    return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::SetWriteTailForOverwrite(
    uint64_t protected_tail_lba) {
  if (nof_log_unlikely(protected_tail_lba < _min_lba ||
                       protected_tail_lba >= _max_lba)) {
    return NOFLOGStatus::InvalidArguments;
  }
  _write_tail = protected_tail_lba;
  RecalculateSpaceLeft();
  return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::PrepareAsyncAppendPlan(
    uint64_t encoded_size, bool alligned, NOFCircleLogAsyncAppendPlan* plan) {
    if(plan == nullptr){
        return NOFLOGStatus::InvalidArguments;
    }
    plan->Reset();
    if(nof_log_unlikely(encoded_size == 0 || !SpaceLeft(encoded_size, alligned))){
        NOFDB_LOG_ERROR("NOFAppendLog: No space to store async data\n");
        return NOFLOGStatus::IOError;
    }

    uint64_t alligned_size = AllignSize(encoded_size, alligned);
    if(nof_log_unlikely(alligned_size != encoded_size)){
        NOFDB_LOG_ERROR("NOFAppendLog: async append expects aligned input\n");
        return NOFLOGStatus::InvalidArguments;
    }
    uint64_t write_lbas = alligned_size / _lba_size;
    uint64_t write_head_before = _write_head;
    uint64_t buffer_offset = 0;

    plan->encoded_size = encoded_size;
    plan->data_lbas = write_lbas;

    if(write_head_before + write_lbas > _max_lba && _write_tail > _min_lba){
        uint64_t first_phase_size = (_max_lba - write_head_before) * _lba_size;
        if(first_phase_size > 0){
            plan->segments[plan->segment_count++] =
                {write_head_before, buffer_offset, first_phase_size};
            buffer_offset += first_phase_size;
        }
        uint64_t second_phase_size = encoded_size - first_phase_size;
        if(second_phase_size > 0){
            plan->segments[plan->segment_count++] =
                {_min_lba, buffer_offset, second_phase_size};
        }
        write_head_before = _min_lba + second_phase_size / _lba_size;
    }else{
        plan->segments[plan->segment_count++] =
            {write_head_before, 0, encoded_size};
        write_head_before += write_lbas;
    }
    if (write_head_before == _max_lba) {
        write_head_before = _min_lba;
    }

    plan->final_write_head = write_head_before;
    return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::CompleteAsyncAppend(
    const NOFCircleLogAsyncAppendPlan& plan) {
    if(nof_log_unlikely(plan.segment_count == 0 || plan.data_lbas == 0)){
        return NOFLOGStatus::InvalidArguments;
    }
    _write_head = plan.final_write_head;
    _space_left = _space_left - plan.data_lbas * _lba_size;
    return NOFLOGStatus::Success;
}

NOFLOGStatus NOFCircleLog::ResetAll() {
  NOFLOGStatus status = NOFLOGStatus::Success;
  _write_head = _write_tail = _min_lba;
  _space_left = (_max_lba - _min_lba) * _lba_size;
  return status;
}

NOFLOGStatus NOFCircleLog::ResetAllForce() { return ResetAll(); }

NOFLOGStatus NOFCircleLog::RecoverPointers() { return NOFLOGStatus(); }

NOFLOGStatus NOFCircleLog::RecoverPointers(uint64_t write_head, uint64_t write_tail){
    NOFLOGStatus status = NOFLOGStatus::Success;
    if(nof_log_unlikely(write_head < _min_lba || write_head >= _max_lba || write_tail < _min_lba || write_tail >= _max_lba)){
      status = NOFLOGStatus::InvalidArguments;
    }
    _write_head = write_head;
    _write_tail = write_tail;
    this->RecalculateSpaceLeft();
    return status;
}

}  // namespace NOF_LOG_NAMESPACE
}
