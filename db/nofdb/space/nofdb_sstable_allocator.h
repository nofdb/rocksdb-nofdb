#ifndef NOFDB_SSTABLE_ALLOCATOR_H
#define NOFDB_SSTABLE_ALLOCATOR_H

#include <atomic>
#include <boost/lockfree/queue.hpp>
#include <iostream>
#include <map>
#include <deque>
#include <mutex>
#include <optional>
#include <sstream>

#include "db/nofdb/nofdb_config_default.h"
#include "rocksdb/iterator.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "db/nofdb/ref_counter.h"
#include "db/nofdb/io/nof_client.h"
#include "db/nofdb/space/nof_log_common.h"
#include "db/nofdb/space/nof_log_status.h"

/**
 * 用于分配新的块地址给 SSTable；
 * 在后台 flush/compaction 任务中通过 allocator 分配空闲地址并返回该地址；
 * 将 LBA 地址是否空闲信息用 bitmap 维护，并提供压缩、恢复。
 */

namespace ROCKSDB_NAMESPACE {

// S16-L02: these allocator constants should eventually move into config.
// unit: byte
#define NOFDB_BLOCK_SIZE 4
#define SST_LEVEL 6
// 1 + NoFDBConfig::lower_concurrency
#define QUEUE_CAPACITY 100
#define BLOCKS_NUM_IN_SST_L0 16384
#define BLOCKS_NUM_IN_SST_LN 32768
#define MAX_SST_L0_NUM 8    // 这个值需要比 lower_concurrency 大
#define MAX_SST_LN_NUM 16

// 每一块连续空闲地址的数据结构
struct FreeLbaItem
{
    // item_id, reserved
    uint64_t id;
    // lba_start, lba_end
    std::pair<uint64_t, uint64_t> lba_range;
    // the block count of this free lba item
    uint64_t lb_count;
    // state, reserved
    // int state;

    FreeLbaItem() {}
    FreeLbaItem(uint64_t lba_s, uint64_t lba_e, uint64_t lb_c) 
    {
        lba_range.first = lba_s;
        lba_range.second = lba_e;
        assert(lb_c == lba_e - lba_s);
        lb_count = lb_c;
    }
    FreeLbaItem(uint64_t lba_s, uint64_t lb_c) 
    {
        lba_range.first = lba_s;
        lba_range.second = lba_s + lb_c;
        lb_count = lb_c;
    }
    FreeLbaItem(FreeLbaItem *&fli)
    {
        lba_range.first = fli->lba_range.first;
        lba_range.second = fli->lba_range.second;
        lb_count = fli->lb_count;
    }
};


class NoFDBSSTableAllocator : public RefCounter
{
public:
    static NoFDBSSTableAllocator* NewNoFDBSSTableAllocator(const NOF_LOG_NAMESPACE::DeviceInfo &info, uint64_t lba_space_start, uint64_t lba_space_end);
    ~NoFDBSSTableAllocator();

    /**
     * @brief split LBA space
     */
    Status InitAllocator();

    /**
     * @brief encode vector LBA bitmap into a string
     * @return a string of bitmap, like: "01001010101110..."
     */
    std::string EncodeFreeLBAs();

    /**
     * @brief decode vector LBA bitmap from a string, and brings lock-free queue back
     * @param lba_bitmap is a string
     */
    Status DecodeFreeLBAsFrom(const std::string &lba_bitmap, const uint64_t* level_used_block_nums);
    
    /**
     * @brief allocate free LBA to sstable
     * @param level of the sstable to be allocated a new LBA
     * @param lba_range of the sstable to be allocated
     */
    Status AllocateSSTableAddr(const uint8_t &level, std::pair<uint64_t, uint64_t> &lba_range);

    /**
     * @brief collect used LBA and recycle
     * @param level of the sstable to be collected
     * @param lba_range of the sstable to be collected
     */
    Status CollectSSTableAddr(const uint8_t &level, const std::pair<uint64_t, uint64_t> &lba_range);

    /** spdk encapsule */

    /**
     * @brief encapsule spdk dma zalloc
     * @return void* pointer
     */
    void *AllocateSPDKDMAZmalloc(size_t size, size_t align, uint64_t *unused);

    /**
     * @brief encapsule spdk dma free
     */
    void CollectSPDKDMA(void *buf);

    /* Utils functions */

    uint64_t GetLbaSize() const;
    std::pair<uint64_t, uint64_t> GetLbaSpace() const;
    std::pair<uint64_t, uint64_t> GetLbaUsedSpace() const;

    /**
     * @brief get bitmap index of an LBA
     * @param level is the level of this LBA
     * @param lba_start is the LBA start address
     * @return return uint64_t index
     */
    uint64_t GetLBABitmapIndex(const uint8_t &level, const uint64_t &lba_start);

    /**
     * @brief get l0 ~ ln available space
     * @param level is the level to be checked
     */
    uint64_t GetSpaceAvailableInFiles(const uint8_t &level) const;
    uint64_t GetSpaceAvailableInBlocks(const uint8_t &level) const;
    uint64_t GetSpaceAvailableInBytes(const uint8_t &level) const;

    /**
     * @brief get l0 ~ ln filled space (total space - available space)
     * @param level is the level to be checked
     */
    uint64_t GetSpaceFilledInFiles(const uint8_t &level) const;
    uint64_t GetSpaceAvailable(const uint8_t &level) const;
    uint64_t GetSpaceFilledInBlocks(const uint8_t &level) const;
    uint64_t GetSpaceFilledInBytes(const uint8_t &level) const;

    /**
     * @brief the ratio of available/used space to total space of the certain level
     * @param level is the level to be checked
     */
    double GetSpaceAvailableFraction(const uint8_t &level) const;
    double GetSpaceFilledFraction(const uint8_t &level) const;

    /**
     * @brief target level is available or not
     * @param level is the level to be checked
     * @return true or false
     */
    bool SpaceAvailable(const uint8_t &level) const; 

    /**
     * @brief Display all information of allocator to a string for manager interface
     */
    std::string DisplayAllocatorInfo();

    /**
     * @brief get ceiling block-alligned size
     */
    size_t GetAllignSizeInBytes(const size_t size) const;

    /**
     * @brief Move a blank block in the move-in layer to the move-out layer during easy-to-understand operations to prevent hard disc read/write operations
     */
    Status TransferAllocatedSSTableLevel(const uint8_t& level_out,
                                         const uint8_t& level_in);
    Status MoveBlankBlock(const uint8_t& level_out, const uint8_t& level_in);
    
    uint64_t GetIndexFromLbaOffset(uint64_t lba_offset);
    uint64_t GetLbaOffsetFromIndex(uint64_t map_index);

private:
    mutable std::mutex allocation_mutex_;

    /** LBA, NoF related params */

    uint64_t lba_size_;

    /** lock-free queue to store different levels of sstables */
    
    // queue size is dynamic
    boost::lockfree::queue<FreeLbaItem*>* free_lbas_;
    // record current free lbas of each level
    std::atomic<uint64_t> free_lbas_count_;
    std::deque<std::atomic<uint64_t>> used_lbas_count_;

    /** bitmap stores the states, and for recover
     * 0 stands for occupied, and
     * 1 stands for free
     */
    // std::vector<std::vector<bool>> lba_bitmap_;

    std::vector<bool> lba_bitmap_;
    uint64_t _lba_bitmap_num;

    // 每层 SSTables 块大小
    uint64_t *level_sstable_max_size_in_blocks_;
    // 实际用到的地址空间结束
    uint64_t lba_space_used_end_;
    uint64_t _lba_space_start;
    uint64_t _lba_space_end;

    NoFDBSSTableAllocator(const NOF_LOG_NAMESPACE::DeviceInfo &info, uint64_t lba_space_start, uint64_t lba_space_end);
};

}   // namespace ROCKSDB_NAMESPACE

#endif
