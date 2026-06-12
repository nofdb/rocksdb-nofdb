// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Thread-safe (provides internal synchronization)

#include "db/nofdb/table/nofdb_table_cache.h"

#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/table/iterators/table_cache_iterator.h"
#include "db/nofdb/utils/nofdb_logger.h"
#include "util/coding.h"

namespace ROCKSDB_NAMESPACE {

static void DeleteEntry(const Slice& key, void* value) {
  LockedIterator* it = reinterpret_cast<LockedIterator*>(value);
  delete it->it;
  delete it;
}

// static void UnrefEntry(void* arg1, void* arg2) {
//   Cache* cache = reinterpret_cast<Cache*>(arg1);
//   Cache::Handle* h = reinterpret_cast<Cache::Handle*>(arg2);
//   cache->Release(h);
// }

NoFDBTableCache::NoFDBTableCache(const Options& options,
                                 const InternalKeyComparator& icmp,
                                 const size_t entries,
                                 NoFDBSSTableManager* ssmanager)
    : icmp_(icmp), options_(options), ssmanager_(ssmanager) 
{
  LRUCacheOptions opts;
  opts.capacity = entries;
  cache_ = NewLRUCache(opts);
}

NoFDBTableCache::~NoFDBTableCache() { cache_.reset(); }

Iterator* NoFDBTableCache::NewIterator(const ReadOptions& options,
  const SSMetaData& meta,
  const uint8_t level,
  NoFDBSSTable** tableptr) {
  if (tableptr != nullptr) {
    *tableptr = nullptr;
  }

  Cache::Handle* handle = nullptr;
  Status s = FindCache(meta, level, &handle);
  if (!s.ok()) {
    NOFDB_LOG_ERROR("ERROR: SSTable cache: Failed getting iterator\n");
    return NewErrorIterator(s);
  }
  LockedIterator* lit = reinterpret_cast<LockedIterator*>(cache_->Value(handle));
  Iterator* raw_iter = lit->it;
  Iterator* wrapped_iter = new TableCacheIterator(lit, raw_iter, this, handle);
  return wrapped_iter;
}

// TRACE: Get
Status NoFDBTableCache::FindCache(const SSMetaData& meta,
                                   const uint8_t level,
                                   Cache::Handle** handle) 
{
  Status s;
  char buf[sizeof(meta.version_no)];
  EncodeFixed64(buf, meta.version_no);
  Slice key(buf, sizeof(buf));
  *handle = cache_->Lookup(key);
  if (*handle == nullptr) {
    Iterator* it = ssmanager_->NewIterator(level, meta, icmp_.user_comparator());
    LockedIterator* lit = new LockedIterator;
    lit->it = it;
    s = cache_->Insert(key, lit, NoFDBConfig::cache_weight, &DeleteEntry, handle);
  }
  return s;
}

// TRACE: Get
Status NoFDBTableCache::Get(const ReadOptions& options,
                            const SSMetaData& meta, const uint8_t level,
                            const Slice& key, std::string* value,
                            EntryStatus* status) 
{
  Cache::Handle* handle = nullptr;
  // TRACE: Get, 这里创建了 Iterator
  Status s = FindCache(meta, level, &handle);
  if (s.ok()) {
    LockedIterator* lit =
        reinterpret_cast<LockedIterator*>(cache_->Value(handle));
    lit->mutex_.Lock();
    Iterator* it = lit->it;
    it->Seek(key);
    if (it->Valid()) {
      ParsedInternalKey parsed_key;
      if (!ParseInternalKey(it->key(), &parsed_key, false).ok()) {
        *status = EntryStatus::notfound;
        NOFDB_LOG_ERROR(
            "ERROR: SSTable cache: corrupt key in table cache, for level %u "
            "and table %lu, str %s\n",
            level, meta.version_no, it->key().ToString().data());
      } else if (parsed_key.type == kTypeDeletion) {
        *status = EntryStatus::deleted;
        value->clear();
      } else {
        *status = EntryStatus::found;
        *value = it->value().ToString();
      }
    } else {
      *status = EntryStatus::notfound;
    }
    lit->mutex_.Unlock();
    cache_->Release(handle);
  }
  return s;
}

Status NoFDBTableCache::LookupIfPresent(
    const SSMetaData& meta, const uint8_t level, const Slice& key,
    NoFDBReadValueLocation* out, EntryStatus* status, bool* cache_hit) {
  if (cache_hit != nullptr) {
    *cache_hit = false;
  }
  if (status != nullptr) {
    *status = EntryStatus::notfound;
  }
  if (out != nullptr) {
    *out = NoFDBReadValueLocation();
  }

  char buf[sizeof(meta.version_no)];
  EncodeFixed64(buf, meta.version_no);
  Cache::Handle* handle = cache_->Lookup(Slice(buf, sizeof(buf)));
  if (handle == nullptr) {
    return Status::OK();
  }
  if (cache_hit != nullptr) {
    *cache_hit = true;
  }

  LockedIterator* lit = reinterpret_cast<LockedIterator*>(cache_->Value(handle));
  lit->mutex_.Lock();
  Iterator* it = lit->it;
  it->Seek(key);
  if (it->Valid()) {
    ParsedInternalKey parsed_key;
    if (!ParseInternalKey(it->key(), &parsed_key, false).ok()) {
      if (status != nullptr) {
        *status = EntryStatus::notfound;
      }
      NOFDB_LOG_ERROR(
          "ERROR: SSTable cache: corrupt key in table cache, for level %u "
          "and table %lu, str %s\n",
          level, meta.version_no, it->key().ToString().data());
    } else if (parsed_key.type == kTypeDeletion) {
      if (status != nullptr) {
        *status = EntryStatus::deleted;
      }
      if (out != nullptr) {
        out->entry_status = EntryStatus::deleted;
        out->internal_key = it->key().ToString();
      }
    } else {
      if (status != nullptr) {
        *status = EntryStatus::found;
      }
      if (out != nullptr) {
        out->entry_status = EntryStatus::found;
        out->internal_key = it->key().ToString();
        out->has_cached_value = true;
        out->cached_value = it->value().ToString();
        out->value_length = static_cast<uint32_t>(out->cached_value.size());
      }
    }
  } else if (status != nullptr) {
    *status = EntryStatus::notfound;
  }
  lit->mutex_.Unlock();
  cache_->Release(handle);
  return Status::OK();
}

void NoFDBTableCache::Evict(const uint64_t ss_number) 
{
  char buf[sizeof(ss_number)];
  EncodeFixed64(buf, ss_number);
  cache_->Erase(Slice(buf, sizeof(buf)));
}
}  // namespace ROCKSDB_NAMESPACE
