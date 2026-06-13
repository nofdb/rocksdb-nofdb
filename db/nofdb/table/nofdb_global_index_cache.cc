#include "db/nofdb/table/nofdb_global_index_cache.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "rocksdb/slice.h"
#include "nofdb_global_index_cache.h"

namespace ROCKSDB_NAMESPACE{

NoFDBGlobalIndexCache::NoFDBGlobalIndexCache(uint8_t whoami, uint64_t lba_size, const Comparator* comparator) : _lba_size(lba_size), _comparator(comparator){
    this->_nof_client = new NoFClient(whoami, true);
    this->_index.reserve(NoFDBConfig::init_global_index_cache_size);
}

NoFDBGlobalIndexCache::~NoFDBGlobalIndexCache(){
    delete this->_nof_client;
}

Status NoFDBGlobalIndexCache::Get(const Slice& key, std::string* value, EntryStatus* status){
    Status function_status = Status::OK();
    int judge = this->FindValue(key, value);
    if(judge == GLOBAL_FIND_VALUE){
        *status = EntryStatus::found;
    }else if(judge == GLOBAL_DELETED){
        *status = EntryStatus::deleted;
    }else if(judge == GLOBAL_NOT_FOUND){
        *status = EntryStatus::notfound;
    }
    return function_status;
}

int NoFDBGlobalIndexCache::LookupValueLocation(const Slice& key,
                                               NoFDBReadValueLocation* out) {
  if (out != nullptr) {
    *out = NoFDBReadValueLocation();
  }
  Slice target_ptr_stripped = ExtractUserKey(key);
  auto location = _index.seek_copy(target_ptr_stripped.ToString());
  if (!location.has_value()) {
    return GLOBAL_NOT_FOUND;
  }

  ParsedInternalKey parsed_key;
  if (!ParseInternalKey(location->str_key, &parsed_key, false).ok()) {
    NOFDB_LOG_ERROR("ERROR: Global index cache: corrupt key in cache, for level str %s\n", location->str_key.data());
    return GLOBAL_NOT_FOUND;
  }
  if (parsed_key.type == kTypeDeletion) {
    if (out != nullptr) {
      out->entry_status = EntryStatus::deleted;
      out->internal_key = location->str_key;
    }
    return GLOBAL_DELETED;
  }
  if (location->value_length == 0) {
    return GLOBAL_NOT_FOUND;
  }
  if (out != nullptr) {
    out->entry_status = EntryStatus::found;
    out->internal_key = location->str_key;
    out->value_offset = location->offset_value;
    out->value_length = location->value_length;
  }
  return GLOBAL_FIND_VALUE;
}

int NoFDBGlobalIndexCache::FindValue(const Slice& key, std::string* value){
  Status status = Status::OK();
  Slice target_ptr_stripped = ExtractUserKey(key);
  auto it = _index.seek(target_ptr_stripped.ToString());
  if (it != nullptr) {
    ParsedInternalKey parsed_key;
    if (!ParseInternalKey(it->str_key, &parsed_key, false).ok()) {
      NOFDB_LOG_ERROR("ERROR: Global index cache: corrupt key in cache, for level str %s\n", it->str_key.data());
      return GLOBAL_NOT_FOUND;
    } else if (parsed_key.type == kTypeDeletion) {
      value->clear();
      return GLOBAL_DELETED;
    } else {
      uint64_t length_to_read = (it->offset_value % this->_lba_size) + it->value_length;
      uint64_t lba_start = it->offset_value / this->_lba_size;
      if (length_to_read == 0 || it->value_length == 0) {
        return GLOBAL_NOT_FOUND;
      }
      void* dma_buffer = nullptr;
      uint32_t size = 0;
      if (length_to_read < GLOBAL_MIN_SPDK_READ_SIZE) {
        dma_buffer =
            spdk_dma_zmalloc(GLOBAL_MIN_SPDK_READ_SIZE, this->_lba_size, NULL);
        size = GLOBAL_MIN_SPDK_READ_SIZE;
      } else {
        size = (length_to_read + this->_lba_size - 1) / this->_lba_size *
               this->_lba_size;
        dma_buffer = spdk_dma_zmalloc(size, this->_lba_size, NULL);
      }
      if (nof_log_unlikely(dma_buffer == nullptr)) {
        NOFDB_LOG_ERROR("FindValue: dma_buffer alloc fail\n");
        return GLOBAL_NOT_FOUND;
      }
      uint64_t offset = lba_start * this->_lba_size;
      NoFIORequest batch_io;
      batch_io.buffer = dma_buffer;
      batch_io.offset = offset;
      batch_io.len = size;
      batch_io.source = NoFIOEngineSource::User;
      std::vector<NoFIORequest> batch_submit;
      batch_submit.push_back(batch_io);
      this->_nof_client->submit_local_read_batch(batch_submit);
      this->_nof_client->wait_local_batch();
      value->assign((char*)dma_buffer + (it->offset_value % this->_lba_size),
                    it->value_length);
      spdk_dma_free(dma_buffer);
    }
  } else {
    return GLOBAL_NOT_FOUND;
  }
  return GLOBAL_FIND_VALUE;
}

Status NoFDBGlobalIndexCache::InsertCache(SSTableIndexCompressed* iterator){
  Status status = Status::OK();
  std::vector<std::pair<std::string, IndexValueMap>>* new_kvs = iterator->_index.items();
  uint64_t kv_num = new_kvs->size();
  for(uint64_t i = 0; i < kv_num; i++){
    this->_index.insert((*new_kvs)[i].first, (*new_kvs)[i].second, this->_comparator);
  }
  delete new_kvs;
  if(!NoFDBConfig::use_index_cache){
    delete iterator;
  }
  return status;
}

}  // namespace ROCKSDB_NAMESPACE
