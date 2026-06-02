#include "db/nofdb/table/iterators/merging_iterator.h"
#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "sstable_test.h"
#include "db/nofdb/memtable/nofdb_memtable.h"

#include <iostream>
#include <iomanip>
#include <vector>
#include <array>
#include <deque>
#include <boost/lockfree/queue.hpp>

// #define PRINT_CONTENT
// #define TEST_GET

#define WRITE_BUFFER_SIZE 64<<20

namespace ROCKSDB_NAMESPACE {

/** Global variables */

const static int g_whoami = 0;

/** Definations */

Status SSTableTest::init_nof_initiator()
{
    // init nof initiator
    this->nof_initiator_ = NoFInitiator::get_instance();
    this->nof_initiator_->init(g_whoami);

    return Status::OK();
}

Status SSTableTest::init_device_info()
{
    // init device info
    this->device_info_.lba_cap = this->nof_initiator_->get_block_num();
    this->device_info_.lba_size = this->nof_initiator_->get_block_size();
    this->device_info_.min_lba = 0;
    this->device_info_.max_lba = this->device_info_.min_lba + this->device_info_.lba_cap;
    this->device_info_.max_size_for_single_append = this->nof_initiator_->max_xfer_size();
    
    #ifdef PRINT_CONTENT
    std::cout << std::setfill('=') << std::setw(30) << " Device Info " << std::setfill('=') << std::setw(10) << "\n"
              << "lba_cap: " << this->device_info_.lba_cap << std::endl
              << "lba_size: " << this->device_info_.lba_size << std::endl
              << "min_lba: " << this->device_info_.min_lba << std::endl
              << "max_lba: " << this->device_info_.max_lba << std::endl
              << "max_xfer_size: " << this->device_info_.max_size_for_single_append << std::endl;
    #endif

    return Status::OK();
}

Status SSTableTest::init_sstable_manager() 
{
    this->sstable_manager_ = 
        NoFDBSSTableManager::NewNoFDBSSTableManager(g_whoami, device_info_).value_or(nullptr);
    if (sstable_manager_ == nullptr) 
    {
      std::cout << "ERROR: Could not initialise SSTable manager" << std::endl;;
      return Status::Corruption();
    }
    sstable_manager_->Ref();
    // Add init sstable manager, and manager initializes sstable allocator
    sstable_manager_->InitManager();
    
    #ifdef PRINT_CONTENT
    std::cout << this->sstable_manager_->LayoutDivisionString() << std::endl;
    #endif

    return Status::OK();
}

static std::vector<std::pair<Slice, Slice>> in_order_search(InternalKeyComparator ucmp, int begin, int end) 
{
    std::vector<std::pair<Slice, Slice>> slices;
    for (int i = begin; i < end; i++) 
    {
        std::string *k = new std::string(std::to_string(i) + "11111111");
        std::string *v = new std::string(std::to_string(i));
        slices.push_back(std::pair<Slice, Slice>(Slice(*k), Slice(*v)));
    }

    // const Comparator* icmp = ucmp.user_comparator();
    // std::sort(slices.begin(), slices.end(),
    //           [icmp](const std::pair<Slice, Slice>& s1, const std::pair<Slice, Slice>& s2) -> bool {
    //             return icmp->Compare(s1.first, s2.first) < 0;
    //           });

    #ifdef PRINT_CONTENT
    std::cout << "Slices in ordered: " << std::endl;
    for (size_t i = 0; i < slices.size(); i++)
    {
        for (size_t j = 0; j < slices[i].first.size(); j++)
            std::cout << slices[i].first.data()[j];
        std::cout << ", ";
        for (size_t m = 0; m < slices[i].second.size(); m++)
            std::cout << slices[i].second.data()[m];
        std::cout << std::endl;
    }
    #endif

    const Comparator* icmp = ucmp.user_comparator();
    std::sort(slices.begin(), slices.end(),
            [icmp](const std::pair<Slice, Slice>& s1, const std::pair<Slice, Slice>& s2) -> bool {
              return icmp->Compare(s1.first, s2.first) < 0;
            });

    return slices;
}

// no idea what on earth memtable is doing with Slices that length decreases,
// but this workaround is needed.
void safe_check(Slice l, Slice r) 
{
    #ifdef PRINT_CONTENT
    std::cout << "--> safe_check() function: " << std::endl;
    std::cout << "    l.size: " << l.size() << std::endl;
    std::cout << "    r.size: " << r.size() << std::endl;
    for (size_t i = 0; i < l.size(); i++)
        std::cout << l.data()[i];
    std::cout << std::endl;
    for (size_t j = 0; j < r.size(); j++)
        std::cout << r.data()[j];
    std::cout << std::endl;
    #endif
    // assert(l.size() <= r.size());
    assert(memcmp(l.data(), r.data(), r.size()) == 0);
}


void sstable_iterator_test_func(SSTableTest* sstable_test)
{
    DBOptions options;
    WriteOptions woptions;
    InternalKeyComparator icmp = InternalKeyComparator(BytewiseComparator());
    Status s;
    auto env = options.env;
  
    // Initiate
    if (sstable_test == nullptr)
    {
        sstable_test = new SSTableTest();
        sstable_test->init_nof_initiator();
        sstable_test->init_device_info();
        sstable_test->init_sstable_manager();
        sstable_test->sstable_allocator_ = sstable_test->sstable_manager_->GetSSTableAllocator();
    }

    // validate
    assert(sstable_test->sstable_allocator_->GetLbaSize() == sstable_test->device_info_.lba_size);
    assert(sstable_test->sstable_allocator_->GetLbaSpace().first == sstable_test->device_info_.min_lba);
    assert(sstable_test->sstable_allocator_->GetLbaSpace().second == sstable_test->device_info_.max_lba);
    {
        uint64_t total_free_blocks_num = 0;
        uint64_t total_filled_blocks_num = 0;
        for (uint8_t i = 0; i < NoFDBConfig::level_count; i++)
        {
            total_free_blocks_num += sstable_test->sstable_allocator_->GetSpaceAvailableInBlocks(i);
            total_filled_blocks_num += sstable_test->sstable_allocator_->GetSpaceFilledInBlocks(i);
        }
        assert(total_free_blocks_num == sstable_test->sstable_allocator_->GetLbaUsedSpace().second - sstable_test->sstable_allocator_->GetLbaUsedSpace().first);
        assert(total_filled_blocks_num == 0);
    }

    std::cout << "Validation passed. Starting test......" << std::endl << std::endl;


    NoFDBMemtable* mem = new NoFDBMemtable(options, icmp, WRITE_BUFFER_SIZE);
    
    /** write 100 pairs (enough to cause multiple lbas for 4kb lbasize) */

    mem->Ref();
    WriteBatch batch = WriteBatch();
    size_t kv_pairs = 100;
    for (size_t i = 0; i < kv_pairs; i++) 
    {
        std::string k(std::to_string(i) + "11111111");
        std::string v(std::to_string(i));
        batch.Put(Slice(k), Slice(v));
    }
    mem->Write(woptions, &batch);

    std::vector<std::pair<Slice, Slice>> slices_ordered = in_order_search(icmp, 0, kv_pairs);
    
    assert(mem->GetInternalSize() > sstable_test->device_info_.lba_size);
    
    std::vector<SSMetaData> metas;
    sstable_test->sstable_manager_->FlushMemTable(mem, metas, 0, env);
    
    /** Iterator test */
    Iterator* it = sstable_test->sstable_manager_->NewIterator(0, metas[0], icmp.user_comparator());
    it->SeekToFirst();
    assert(it->Valid());
    assert(it->value() == Slice("0"));
    for (int m = 1; m < 5; m++) 
    {
        assert(it->Valid());
        it->Next();
        #ifdef PRINT_CONTENT
        std::cout << "it->key: ";
        for (size_t i = 0; i < it->key().size(); i++)
            std::cout << it->key().data()[i];
        std::cout << std::endl;
        std::cout << "it->value: ";
        for (size_t j = 0; j < it->value().size(); j++)
            std::cout << it->value().data()[j];
        std::cout << std::endl;
        #endif
        safe_check(it->key(), slices_ordered[m].first);
        safe_check(it->value(), slices_ordered[m].second);
    }
    std::string k1(std::to_string(30) + "11111111");
    LookupKey lkey1(Slice(k1), 0);
    it->Seek(lkey1.internal_key());
    assert(it->value() == Slice("30"));
    #ifdef PRINT_CONTENT
    std::cout << "key = 30 check passed" << std::endl;
    #endif
    std::string k2(std::to_string(25) + "11111111");
    LookupKey lkey2(Slice(k2), 0);
    it->Seek(lkey2.internal_key());
    assert(it->value() == Slice("25"));
    #ifdef PRINT_CONTENT
    std::cout << "key = 25 check passed" << std::endl;
    #endif
    it->Prev();
    safe_check(it->value(), slices_ordered[17].second);
    it->Next();
    safe_check(it->value(), slices_ordered[18].second);

    it->SeekToFirst();
    safe_check(it->value(), slices_ordered[0].second);
    // FIXME: SeekToLast 函数有问题
    it->SeekToLast();
    safe_check(it->value(), slices_ordered[99].second);
    it->Prev();
    safe_check(it->value(), slices_ordered[98].second);
    it->SeekToLast();
    it->Next();
    assert(!it->Valid());
    mem->Unref();

    std::cout << "Normal SSTable iterator test passed" << std::endl;

    // sstable_test->~SSTableTest();
    // return;

    std::cout << std::endl << "Starting merging iterator test..." << std::endl << std::endl;
 
    // merge iterators
    mem = new NoFDBMemtable(options, icmp, WRITE_BUFFER_SIZE);
    mem->Ref();
    batch = WriteBatch();
    for (size_t i = 0; i < kv_pairs; i += 2) 
    {
        std::string k(std::to_string(i) + "11111111");
        batch.Put(Slice(k), Slice(std::to_string(i)));
    }
    mem->Write(woptions, &batch);
    std::vector<SSMetaData> meta_m1;
    sstable_test->sstable_manager_->FlushMemTable(mem, meta_m1, 0, env);
    mem->Unref();
    mem = new NoFDBMemtable(options, icmp, WRITE_BUFFER_SIZE);
    mem->Ref();
    batch = WriteBatch();
    for (size_t i = 1; i < kv_pairs; i += 2) 
    {
        std::string k(std::to_string(i) + "11111111");
        batch.Put(Slice(k), Slice(std::to_string(i)));
    }
    mem->Write(woptions, &batch);
    std::vector<SSMetaData> meta_m2;
    sstable_test->sstable_manager_->FlushMemTable(mem, meta_m2, 0, env);
    mem->Unref();
    Iterator* m1 = sstable_test->sstable_manager_->NewIterator(0, meta_m1[0], icmp.user_comparator());
    Iterator* m2 = sstable_test->sstable_manager_->NewIterator(0, meta_m2[0], icmp.user_comparator());
    Iterator** m12 = new Iterator* [2] { m1, m2 };
    Iterator* merged = NewMergingIterator(icmp.user_comparator(), m12, 2);
    merged->SeekToFirst();
    assert(merged->Valid());
    merged->SeekToLast();
    safe_check(merged->key(), slices_ordered[99].first);
    assert(merged->Valid());
    merged->Prev();
    safe_check(merged->key(), slices_ordered[98].first);

    merged->SeekToFirst();
    for (size_t i = 1; i <= kv_pairs; i++) 
    {
        std::cout << std::endl;
        safe_check(merged->key(), slices_ordered[i - 1].first);
        merged->Next();
    }
    #ifdef PRINT_CONTENT
    std::cout << "merge traversal ended" << std::endl;
    #endif
    assert(!merged->Valid());
    
    /** Test end */

    std::cout << "All test passed" << std::endl;

    sstable_test->~SSTableTest();
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv)
{
    ROCKSDB_NAMESPACE::SSTableTest *sstable_test = nullptr;

    // do test
    ROCKSDB_NAMESPACE::sstable_iterator_test_func(sstable_test);

    return 0;
}
