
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

void sstable_manager_test_func(SSTableTest* sstable_test) 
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

    /** Test: 1 pair */

    std::cout << "Testing 1 pair......" << std::endl << std::endl;
    
    NoFDBMemtable* mem = new NoFDBMemtable(options, icmp, WRITE_BUFFER_SIZE);
    mem->Ref();
    // assert(mem->GetInternalSize() == 0);
    
    WriteBatch batch;
    batch.Put(Slice("12311111111"), Slice("45611111111"));
    batch.Put(Slice("12322222222"), Slice("45622222222"));
    batch.Put(Slice("12333333333"), Slice("45633333333"));
    mem->Write(woptions, &batch);
    
    std::vector<SSMetaData> metas_1_pair;
    sstable_test->sstable_manager_->FlushMemTable(mem, metas_1_pair, 0, env);
    
    // wait several seconds to ensure write is done
    std::cout << "Waiting for writes end......" << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(3));

    #ifdef TEST_GET
    std::string value;
    EntryStatus stata;
    std::cout << std::endl << "Start getting kv..." << std::endl << std::endl;
    LookupKey lkey(Slice("12311111111"), 0);
    s = sstable_test->sstable_manager_->Get(0, icmp, lkey.internal_key(), &value, (metas_1_pair[metas_1_pair.size() - 1]), &stata);

    assert(s.ok());
    assert(Slice(value) == Slice("45611111111"));
    assert(metas_1_pair[metas_1_pair.size() - 1].LBAInfo.lba_start_ == sstable_test->device_info_.min_lba);
    assert(metas_1_pair[metas_1_pair.size() - 1].kv_count == 3);
    assert(metas_1_pair[metas_1_pair.size() - 1].LBAInfo.lba_offset_ == 1);
    #endif
    std::cout << print_lba_space(sstable_test->sstable_allocator_, "1 pair");

    std::cout << "1 pair test passed" << std::endl << std::endl;

    /** Test: 100 pairs (enough to cause multiple lbas for 4kb lbasize) */

    std::cout << "Testing 100 pairs......" << std::endl << std::endl;

    size_t kv_pairs = 100;

    mem->Unref();
    mem = new NoFDBMemtable(options, icmp, WRITE_BUFFER_SIZE);
    mem->Ref();
    
    // WriteBatch batch;
    batch = WriteBatch();
    for (size_t i = 0; i < kv_pairs; i++) 
    {
        std::string k(std::to_string(i) + "11111111");
        batch.Put(Slice(k), Slice(std::to_string(i % 20)));
    }
    mem->Write(woptions, &batch);

    assert(mem->GetInternalSize() > sstable_test->device_info_.lba_size);
    
    std::vector<SSMetaData> metas_100_pairs;
    sstable_test->sstable_manager_->FlushMemTable(mem, metas_100_pairs, 0, env);
    uint64_t lbas = (mem->GetInternalSize() + sstable_test->device_info_.lba_size - 1) / sstable_test->device_info_.lba_size;
    
    #ifdef TEST_GET
    assert(metas_100_pairs[0].kv_count == kv_pairs);
    assert(metas_100_pairs[0].LBAInfo.lba_offset_ <= lbas);
    assert(metas_100_pairs[0].smallest.user_key() ==
                InternalKey(Slice("011111111"), 0, kTypeValue).user_key());
    assert(metas_100_pairs[0].largest.user_key() ==
                InternalKey(Slice("9911111111"), 0, kTypeValue).user_key());

    // wait several seconds to ensure write is done
    std::cout << "Waiting for writes end......" << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(5));
    
    // std::string value;
    // EntryStatus stata;
    for (size_t i = 0; i < kv_pairs; i++) 
    {
        value.clear();
        std::string k(std::to_string(i) + "11111111");
        LookupKey lkey(Slice(k), 0);
        s = sstable_test->sstable_manager_->Get(0, icmp, lkey.internal_key(), &value, metas_100_pairs[0], &stata);
        assert(s.ok());
        assert(stata == EntryStatus::found);
        assert(Slice(std::to_string(i % 20)) == Slice(value));
    }
    #endif

    std::cout << "Waiting for writes end......" << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(10));

    std::cout << print_lba_space(sstable_test->sstable_allocator_, "100 pairs");
    
    std::cout << "100 pairs test passed" << std::endl << std::endl;

    // store all metas
    std::vector<std::vector<SSMetaData*>> metas(NoFDBConfig::level_count);
    
    /** Test: fill all the L0 LBA space */

    std::cout << "Testing filling L0 LBA space......" << std::endl << std::endl;

    Status s_fill = Status::OK();
    SSMetaData* m_tmp;
    while (s_fill.ok())
    {
        mem->Unref();
        mem = new NoFDBMemtable(options, icmp, WRITE_BUFFER_SIZE);
        mem->Ref();
        batch = WriteBatch();

        for (size_t i = 0; i < kv_pairs; i++)
        {
            std::string k(std::to_string(i) + "11111111");
            batch.Put(Slice(k), Slice(std::to_string(i % 20)));
        }
        mem->Write(woptions, &batch);
        
        std::vector<SSMetaData> metas_tmp;
        s_fill = sstable_test->sstable_manager_->FlushMemTable(mem, metas_tmp, 0, env);
        if (!s_fill.ok())
        {
            std::cout << "Space maybe is filled" << std::endl;
            std::cout << print_lba_space(sstable_test->sstable_allocator_, "Fill LBA Space");
            break;
        }
        for (auto m : metas_tmp)
        {
            m_tmp = new SSMetaData(m);
            metas[m_tmp->level].push_back(m_tmp);
        }
    }

    std::cout << "Waiting for writes end......" << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(5));

    std::cout << std::endl << "Filling L0 LBA Space test passed" << std::endl << std::endl;

    /** Test: delete SSTable */

    std::cout << "Testing deletion......" << std::endl << std::endl;

    std::vector<SSMetaData*> delete_metas;
    std::vector<SSMetaData*> remain_metas;

    Status s_delete = sstable_test->sstable_manager_->DeleteL0Table(metas[0], remain_metas);
    assert(s_delete.ok());
    std::cout << print_lba_space(sstable_test->sstable_allocator_, "Delete L0 SSTable");

    std::cout << "Deletion test passed" << std::endl << std::endl;

    /** Test: recover */

    std::cout << "Testing recover......" << std::endl << std::endl;
    std::cout << "LBA Space Before Encoding: " << std::endl;
    std::cout << print_lba_space(sstable_test->sstable_allocator_, "LBA Space Before Encoding");
    std::string recover_data = sstable_test->sstable_manager_->GetRecoveryData();
    std::cout << "recover data: " << recover_data << std::endl << std::endl;

    // create a new allocator
    NoFDBSSTableAllocator *new_allocator = NoFDBSSTableAllocator::NewNoFDBSSTableAllocator(sstable_test->device_info_);
    new_allocator->Ref();
    new_allocator->DecodeFreeLBAsFrom(recover_data);
    std::cout << "LBA Space After Encoding: " << std::endl;
    std::cout << print_lba_space(new_allocator, "New Allocator LBA Space");
    new_allocator->Unref();

    std::cout << "Recover test passed" << std::endl;

    /** Test end */
    sstable_test->~SSTableTest();
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) 
{
    ROCKSDB_NAMESPACE::SSTableTest *sstable_test = nullptr;

    // do test
    ROCKSDB_NAMESPACE::sstable_manager_test_func(sstable_test);

    return 0;
}