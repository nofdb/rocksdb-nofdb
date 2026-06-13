#include "db/nofdb/table/nofdb_index_compressed.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include <cstdint>

namespace ROCKSDB_NAMESPACE{

namespace {

bool IsValidInternalKeyForUserExtraction(const Slice& key) {
  return key.size() >= kNumInternalBytes;
}

bool NextEntryOffsetIsValid(const char* data, uint64_t data_size,
                            const Slice& value, uint64_t* offset) {
  if (data == nullptr || value.data() == nullptr) {
    return false;
  }
  const uintptr_t base = reinterpret_cast<uintptr_t>(data);
  const uintptr_t limit = base + data_size;
  const uintptr_t value_begin = reinterpret_cast<uintptr_t>(value.data());
  const uintptr_t value_size = static_cast<uintptr_t>(value.size());
  if (limit < base || value_begin < base || value_begin > limit ||
      value_size > data_size || value_begin + value_size < value_begin ||
      value_begin + value_size > limit) {
    return false;
  }
  *offset = static_cast<uint64_t>(value_begin + value_size - base);
  return true;
}

}

SSTableIndexCompressed::SSTableIndexCompressed(
        const Comparator* comparator, char* data, uint64_t data_size,
        uint64_t num_restarts, uint64_t addr_start, uint64_t lba_size, bool delete_data) : _comparator(comparator),
        _data(data),
        _num_restarts(num_restarts),
        _kv_pairs_offset(sizeof(uint64_t) * (num_restarts + 2)),
        _current(0),
        _restart_index(0),
        _data_size(data_size),
        _addr_start(addr_start),
        _lba_size(lba_size){
    this->_index.reserve(100000);
    if (_num_restarts == 0 || _kv_pairs_offset > _data_size) {
      CorruptionError();
    } else {
      this->SeekToFirst();
      while(this->Valid()){
        this->Next();
      }
    }
    if(delete_data){
      delete[] this->_data;
      this->_data = nullptr;
    }
}

SSTableIndexCompressed::~SSTableIndexCompressed(){
}

void SSTableIndexCompressed::Next(){
    assert(Valid());
    ParseNextKey();
}

void SSTableIndexCompressed::SeekToFirst(){
    SeekToRestartPoint(0);
    ParseNextKey();
}

void SSTableIndexCompressed::SeekToLast(){
    SeekToRestartPoint(_num_restarts - 1);
    while (NextEntryOffset() < _data_size){
        this->Next();
    }
}

void SSTableIndexCompressed::SeekForPrev(const Slice& target){
    Seek(target);
    Prev();
}

void SSTableIndexCompressed::Prev(){
    assert(Valid());

    const uint64_t original = _current;
    while (GetRestartPoint(_restart_index) >= original) {
        if (_restart_index == 0) {
            _current = _kv_pairs_offset;
            _restart_index = 0;
            return;
        }
        _restart_index--;
    }

    SeekToRestartPoint(_restart_index);
    do {
    } while (ParseNextKey() && NextEntryOffset() < original);
}

void SSTableIndexCompressed::Seek(const Slice& target){
    if (!IsValidInternalKeyForUserExtraction(target)) {
        CorruptionError();
        return;
    }
    Slice target_ptr_stripped = ExtractUserKey(target);
    uint64_t left = 0;
    uint64_t right = _num_restarts - 1;

    int current_key_compare = 0;

    if (Valid()) {
        if (!IsValidInternalKeyForUserExtraction(_key)) {
            CorruptionError();
            return;
        }
        current_key_compare = Compare(ExtractUserKey(_key), target_ptr_stripped);
        if (current_key_compare < 0) {
            left = _restart_index;
        } else if (current_key_compare > 0) {
            right = _restart_index;
        } else {
            return;
        }
    }

    while (left < right) {
        uint64_t mid = (left + right + 1) / 2;
        uint64_t region_offset = GetRestartPoint(mid);
        uint32_t shared, non_shared, value_length;
        const char* key_ptr = NoFDBEncoding::DecodeEncodedEntry(
            _data + region_offset, _data + _data_size, &shared, &non_shared,
            &value_length);
        if (key_ptr == nullptr || (shared != 0)) {
            CorruptionError();
            return;
        }
        Slice mid_key(key_ptr, non_shared);
        if (!IsValidInternalKeyForUserExtraction(mid_key)) {
            CorruptionError();
            return;
        }
        if (Compare(ExtractUserKey(mid_key), target_ptr_stripped) < 0) {
            left = mid;
        } else {
            right = mid - 1;
        }
    }
    assert(current_key_compare == 0 || Valid());
    bool skip_seek = left == _restart_index && current_key_compare < 0;
    if (!skip_seek) {
        SeekToRestartPoint(left);
    }

    while (true) {
        if (!ParseNextKey()) {
            return;
        }
        if (!IsValidInternalKeyForUserExtraction(_key)) {
            CorruptionError();
            return;
        }
        if (Compare(ExtractUserKey(_key), target_ptr_stripped) >= 0) {
            if (Compare(ExtractUserKey(_key), target_ptr_stripped) != 0) {
                _current = _data_size;
                _restart_index = _num_restarts;
                _key.clear();
                _value.clear();
            }
            return;
        }
    }
}

int SSTableIndexCompressed::FindValue(const Slice& key, std::string* value, NoFClient* nof_client) const{
    IndexValueMap location;
    int lookup = LookupValueLocation(key, &location);
    if (lookup != FIND_VALUE) {
        if (lookup == DELETED) {
            value->clear();
        }
        return lookup;
    }

    uint64_t length_to_read = (location.offset_value % this->_lba_size) + location.value_length;
    uint64_t lba_start = location.offset_value / this->_lba_size;
    if(length_to_read == 0 || location.value_length == 0){
        return NOT_FOUND;
    }
    void* dma_buffer = nullptr;
    uint32_t size = 0;
    if(length_to_read < MIN_SPDK_READ_SIZE){
        dma_buffer = spdk_dma_zmalloc(MIN_SPDK_READ_SIZE, this->_lba_size, NULL);
        size = MIN_SPDK_READ_SIZE;
    }else{
        size = (length_to_read + this->_lba_size - 1) / this->_lba_size * this->_lba_size;
        dma_buffer = spdk_dma_zmalloc(size, this->_lba_size, NULL);
    }
    if(nof_log_unlikely(dma_buffer == nullptr)){
        NOFDB_LOG_ERROR("FindValue: dma_buffer alloc fail\n");
        return NOT_FOUND;
    }
    uint64_t offset = lba_start * this->_lba_size;
#ifdef BATCH_SUBMIT
    NoFIORequest batch_io;
    batch_io.buffer = dma_buffer;
    batch_io.offset = offset;
    batch_io.len = size;
    batch_io.source = NoFIOEngineSource::Metadata;
    std::vector<NoFIORequest> batch_submit;
    batch_submit.push_back(batch_io);
    nof_client->submit_local_read_batch(batch_submit);
    nof_client->wait_local_batch();
#else
    NOFLOG::LogOperationCompletion completion;
    completion.finished = false;
    completion.error_code = 0;
    completion.buffer = nullptr;
    nof_client->submit_background_read<NOFLOG::complete_function, NOFLOG::LogOperationCompletion*>(
        offset, size, dma_buffer, NOFLOG::LogCompleteFunction, &completion,
        NoFIOEngineSource::Metadata);
    while(!completion.finished){
        usleep(10);
    }
#endif
    value->assign((char*)dma_buffer + (location.offset_value % this->_lba_size), location.value_length);
    spdk_dma_free(dma_buffer);
    return FIND_VALUE;
}

int SSTableIndexCompressed::LookupValueLocation(const Slice& key,
                                                IndexValueMap* out) const {
    if (!IsValidInternalKeyForUserExtraction(key)) {
        return NOT_FOUND;
    }
    Slice target_ptr_stripped = ExtractUserKey(key);
    auto it = _index.seek(target_ptr_stripped.ToString());
    if (it.has_value()){
        ParsedInternalKey parsed_key;
        if (!ParseInternalKey(it->str_key, &parsed_key, false).ok()) {
            NOFDB_LOG_ERROR("ERROR: SSTable cache: corrupt key in table cache, for level str %s\n", it->str_key.data());
            return NOT_FOUND;
        }else if(parsed_key.type == kTypeDeletion){
            if (out != nullptr) {
                *out = *it;
            }
            return DELETED;
        }else{
            if (it->value_length == 0) {
                return NOT_FOUND;
            }
            if (out != nullptr) {
                *out = *it;
            }
        }
    }else{
        return NOT_FOUND;
    }
    return FIND_VALUE;
}

uint64_t SSTableIndexCompressed::GetRestartPoint(uint64_t index){
    assert(index < _num_restarts);
    return DecodeFixed64(_data + (index + 2) * sizeof(uint64_t)) + _kv_pairs_offset;
}

void SSTableIndexCompressed::SeekToRestartPoint(uint64_t index){
    _key.clear();
    _restart_index = index;
    uint64_t offset = GetRestartPoint(index);
    if (offset >= _data_size) {
        CorruptionError();
        return;
    }
    _value = Slice(_data + offset, 0);
}

void SSTableIndexCompressed::CorruptionError(){
    NOFDB_LOG_ERROR(
        "ERROR: SSTableIndexCompressed: Corrupt entry in SSTable block "
        "%lu/%lu \n",
        _current, _data_size);
    _current = _data_size;
    _restart_index = _num_restarts;
    _status = Status::Corruption("bad entry in block");
    _key.clear();
    _value.clear();
}

bool SSTableIndexCompressed::ParseNextKey() {
  if (!_status.ok()) {
    return false;
  }
  if (!NextEntryOffsetIsValid(_data, _data_size, _value, &_current)) {
    CorruptionError();
    return false;
  }
  const char* p = _data + _current;
  const char* limit = _data + _data_size;
  if (p >= limit) {
    _current = _data_size;
    _restart_index = 0;
    return false;
  }

  uint32_t shared, non_shared, value_length;
  p = NoFDBEncoding::DecodeEncodedEntry(p, limit, &shared, &non_shared,
                                        &value_length);
  if (p == nullptr || _key.size() < shared) {
    CorruptionError();
    return false;
  } else {
    _key.resize(shared);
    _key.append(p, non_shared);
    if (!IsValidInternalKeyForUserExtraction(_key)) {
      CorruptionError();
      return false;
    }
    IndexValueMap value;
    value.str_key = _key;
    const uint64_t value_offset = static_cast<uint64_t>(p + non_shared - _data) + this->_addr_start;
    value.offset_value = value_offset;
    value.value_length = value_length;
#ifdef USE_TLKVCACHE
    value.str_value.clear();
#endif
    this->_index.insert(ExtractUserKey(_key).ToString(), value);
    _value = Slice(p + non_shared, value_length);
    while (_restart_index + 1 < _num_restarts &&
           GetRestartPoint(_restart_index + 1) < _current) {
      ++_restart_index;
    }
    return true;
  }
}

};  // namespace ROCKSDB_NAMESPACE
