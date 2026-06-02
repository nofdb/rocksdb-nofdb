#ifndef SSTABLE_TEST_H
#define SSTABLE_TEST_H

#include "db/nofdb/table/nofdb_sstable_manager.h"
#include "db/nofdb/nofdb_config_default.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/io/nof_initiator.h"

#include <sstream>

namespace ROCKSDB_NAMESPACE 
{
/** Declarations */

class SSTableTest
{
// convenient for directly invocation
public:
    NoFDBSSTableAllocator *sstable_allocator_;
    NoFDBSSTableManager *sstable_manager_;
    NoFInitiator *nof_initiator_;

    NOF_LOG_NAMESPACE::DeviceInfo device_info_;

public:
    SSTableTest();
    ~SSTableTest();

    /** functions */

    Status init_nof_initiator();
    Status init_device_info();
    Status init_sstable_manager();
    // Status init_sstable_allocator();
};

SSTableTest::SSTableTest()
{}

SSTableTest::~SSTableTest()
{
    if (this->sstable_allocator_ != nullptr)
        this->sstable_allocator_->Unref();
    if (this->sstable_manager_ != nullptr)
        this->sstable_manager_->Unref();
    if (this->nof_initiator_ != nullptr)
        this->nof_initiator_->shutdown();
}

/** helper functions */

std::string print_metadata(const SSMetaData &meta)
{
    std::ostringstream div;

    div << "\n========== Metadata Info ==========\n"
        << "refs: " << meta.refs << "\n"
        << "allowed_seeks: " << meta.allowed_seeks << "\n"
        << "version_no: " << meta.version_no << "\n"
        << "L0: \n"
        << "    parallel_no: " << static_cast<unsigned int>(meta.L0.parallel_no) << "\n"
        << "    version_no: " << meta.L0.version_no << "\n"
        << "LBAInfo: \n"
        << "    lba_start_: " << meta.LBAInfo.lba_start_ << "\n"
        << "    lba_end_: " << meta.LBAInfo.lba_end_ << "\n"
        << "    lba_count_: " << meta.LBAInfo.lba_count_ << "\n"
        << "    lba_offset_: " << meta.LBAInfo.lba_offset_ << "\n"
        << "level: " << static_cast<unsigned int>(meta.level) << "\n"
        << "kv_count: " << meta.kv_count << "\n";
        // << "smallest: " << meta.smallest.user_key << "\n"
        // << "largest: " << meta.largest << "\n";

    return div.str();
}

std::string print_lba_space(NoFDBSSTableAllocator *allocator, std::string title)
{
    std::ostringstream div;
    // div << title;
    div << allocator->DisplayAllocatorInfo() << "\n";
    
    return div.str();
}

}  // namespace ROCKSDB_NAMESPACE

#endif