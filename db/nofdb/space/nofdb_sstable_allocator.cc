#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_sstable.h"

#include <iomanip>
#include "nofdb_sstable_allocator.h"

namespace ROCKSDB_NAMESPACE {

// private
// TRACE: Init Allocator
NoFDBSSTableAllocator::NoFDBSSTableAllocator(const NOF_LOG_NAMESPACE::DeviceInfo &info, uint64_t lba_space_start, uint64_t lba_space_end)
                        : lba_size_(info.lba_size), _lba_bitmap_num(0), _lba_space_start(lba_space_start), _lba_space_end(lba_space_end)
{
    // 每层 sstable 块大小
    this->level_sstable_max_size_in_blocks_ = new uint64_t[NoFDBConfig::level_count];
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++)
    {
        this->level_sstable_max_size_in_blocks_[i] = NoFDBConfig::level_sstable_max_size_in_bytes[i] / this->lba_size_;
    }
    // set current used lba space end address
    this->lba_space_used_end_ = _lba_space_start;

    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        _lba_bitmap_num += NoFDBConfig::level_sstable_max_count[i];
        this->used_lbas_count_.emplace_back(0);
    }
    this->free_lbas_count_ = 0;
    this->free_lbas_ = new boost::lockfree::queue<FreeLbaItem*>(this->_lba_bitmap_num);
    this->lba_bitmap_.resize(_lba_bitmap_num);
    assert(this->used_lbas_count_.size() == NoFDBConfig::level_count);
}

NoFDBSSTableAllocator::~NoFDBSSTableAllocator(){
}

// TRACE: Init Allocator
NoFDBSSTableAllocator* NoFDBSSTableAllocator::NewNoFDBSSTableAllocator(const NOF_LOG_NAMESPACE::DeviceInfo &info, uint64_t lba_space_start, uint64_t lba_space_end){
    return new NoFDBSSTableAllocator(info, lba_space_start, lba_space_end);
}

Status NoFDBSSTableAllocator::InitAllocator(){
    Status status = Status::OK();

    uint64_t all_level_total_blocks = 0;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        all_level_total_blocks += this->level_sstable_max_size_in_blocks_[i] * NoFDBConfig::level_sstable_max_count[i];
    }

    if ((_lba_space_end - _lba_space_start) < all_level_total_blocks){
        NOFDB_LOG_ERROR("ERROR: Initializing SSTable Allocator: insufficient LBA space\n");
        return Status::NoSpace();
    }

    uint64_t map_index = 0;
    uint64_t lba_split_offset = _lba_space_start;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        for (uint64_t j = 0; j < NoFDBConfig::level_sstable_max_count[i]; j++){
            auto fli_tmp = new FreeLbaItem(lba_split_offset, this->level_sstable_max_size_in_blocks_[i]);
            if (!this->free_lbas_->push(fli_tmp)){
                NOFDB_LOG_ERROR("ERROR: Pushing free LBA into lock-free queue failed\n");
                return Status::Corruption();
            }

            this->free_lbas_count_.fetch_add(1);
            
            this->lba_bitmap_[map_index++] = 1;

            lba_split_offset += this->level_sstable_max_size_in_blocks_[i];
        }
    }

    assert(lba_split_offset <= _lba_space_end);

    this->lba_space_used_end_ = lba_split_offset;

    map_index = 0;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        for (uint64_t j = 0; j < NoFDBConfig::level_sstable_max_count[i]; j++){
            if (!this->lba_bitmap_[map_index++]){
                NOFDB_LOG_ERROR("ERROR: Unmatched bitmap\n");
                exit(-1);
            }
        }
    }

    return status;
}

std::string NoFDBSSTableAllocator::EncodeFreeLBAs(){
    uint64_t map_index = 0;
    std::string lba_bitmap_str = "";
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++)
        for (uint64_t j = 0; j < NoFDBConfig::level_sstable_max_count[i]; j++)
            lba_bitmap_str += ('0' + this->lba_bitmap_[map_index++]);

    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        NOFDB_LOG_INFO("The level %u used blacks is %lu\n", i, this->used_lbas_count_[i].load());
    }
    return lba_bitmap_str;
}

Status NoFDBSSTableAllocator::DecodeFreeLBAsFrom(const std::string &lba_bitmap_str, const uint64_t* level_used_block_nums){
    Status status = Status::OK();

    uint64_t all_level_total_blocks = 0;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        all_level_total_blocks += this->level_sstable_max_size_in_blocks_[i] * NoFDBConfig::level_sstable_max_count[i];
    }

    if ((_lba_space_end - _lba_space_start) < all_level_total_blocks){
        NOFDB_LOG_ERROR("ERROR: Initializing SSTable Allocator: insufficient LBA space\n");
        return Status::NoSpace();
    }

    FreeLbaItem* temp = new FreeLbaItem;
    while(this->free_lbas_->pop(temp)){ this->free_lbas_count_.fetch_sub(1); } //这里修改逻辑，recover后包含空闲块信息，需覆盖init设置的信息
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        this->used_lbas_count_[i] = level_used_block_nums[i];
    }
    for(uint64_t i = 0; i < this->_lba_bitmap_num; i++){
        this->lba_bitmap_[i] = (bool)(lba_bitmap_str[i] - '0');
        if(this->lba_bitmap_[i] == 1){
            uint64_t lba_offset = this->GetLbaOffsetFromIndex(i);
            auto fli_tmp = new FreeLbaItem(lba_offset, this->level_sstable_max_size_in_blocks_[0]);
            if (!this->free_lbas_->push(fli_tmp)){
                NOFDB_LOG_ERROR("ERROR: Pushing free LBA into lock-free queue failed\n");
                return Status::Corruption();
            }
            this->free_lbas_count_.fetch_add(1);
        }
    }

    return status;
}

Status NoFDBSSTableAllocator::AllocateSSTableAddr(const uint8_t &level, std::pair<uint64_t, uint64_t> &lba_range){
    std::lock_guard<std::mutex> lock(allocation_mutex_);
    Status status = Status::OK();

    if (level >= NoFDBConfig::level_count){
        NOFDB_LOG_ERROR("ERROR: Invalid level");
        return Status::Corruption();
    }

    if (this->free_lbas_->empty()){
        NOFDB_LOG_ERROR("ERROR: Allocating LN SSTable: insufficient LBA space\n");
        return Status::NoSpace();
    }

    FreeLbaItem *fli = nullptr;
    if (!this->free_lbas_->pop(fli)){
        NOFDB_LOG_ERROR("ERROR: Allocating LN SSTable: pop from lock-free queue failed\n");
        return Status::Corruption();
    }

    this->free_lbas_count_.fetch_sub(1);
    this->used_lbas_count_[level].fetch_add(1);
    
    lba_range.first = fli->lba_range.first;
    lba_range.second = fli->lba_range.second;

    uint64_t map_index = this->GetIndexFromLbaOffset(fli->lba_range.first);
    this->lba_bitmap_[map_index] = 0;
    
    return status;
}

Status NoFDBSSTableAllocator::CollectSSTableAddr(const uint8_t &level, const std::pair<uint64_t, uint64_t> &lba_range){
    std::lock_guard<std::mutex> lock(allocation_mutex_);
    Status status = Status::OK();

    if (level >= NoFDBConfig::level_count){
        NOFDB_LOG_ERROR("ERROR: Invalid level");
        return Status::Corruption();
    }

    uint64_t to_collect_sstable_size_in_blocks = lba_range.second - lba_range.first;
    if (to_collect_sstable_size_in_blocks != this->level_sstable_max_size_in_blocks_[level]){
        NOFDB_LOG_ERROR("ERROR: Collecting SSTable: invalid SSTable size\n");
        return Status::Corruption();
    }

    auto fli_tmp = new FreeLbaItem(lba_range.first, lba_range.second, to_collect_sstable_size_in_blocks);
    if (!this->free_lbas_->push(fli_tmp)){
        NOFDB_LOG_ERROR("ERROR: Collecting SSTable: push to lock-free queue failed\n");
        return Status::Corruption();
    }

    this->free_lbas_count_.fetch_add(1);
    this->used_lbas_count_[level].fetch_sub(1);

    uint64_t map_index = this->GetIndexFromLbaOffset(lba_range.first);
    this->lba_bitmap_[map_index] = 1;

    return status;
}

void* NoFDBSSTableAllocator::AllocateSPDKDMAZmalloc(size_t size, size_t align, uint64_t *unused){
    return spdk_dma_zmalloc(size, align, unused);
}

    
void NoFDBSSTableAllocator::CollectSPDKDMA(void *buf){
    return spdk_dma_free(buf);
}

uint64_t NoFDBSSTableAllocator::GetLbaSize() const{ 
    return this->lba_size_; 
}

std::pair<uint64_t, uint64_t> NoFDBSSTableAllocator::GetLbaSpace() const{ 
    return std::pair<uint64_t, uint64_t>(_lba_space_start, _lba_space_end); 
}

std::pair<uint64_t, uint64_t> NoFDBSSTableAllocator::GetLbaUsedSpace() const{ 
    return std::pair<uint64_t, uint64_t>(_lba_space_start, this->lba_space_used_end_); 
}

uint64_t NoFDBSSTableAllocator::GetLBABitmapIndex(const uint8_t &level, const uint64_t &lba_start){
    assert(level < NoFDBConfig::level_count);

    uint64_t level_lba_start = _lba_space_start;
    for (int i = 0; i < level; i++){
        level_lba_start += NoFDBConfig::level_sstable_max_count[i] * this->level_sstable_max_size_in_blocks_[i];
    }

    uint64_t index = (lba_start - level_lba_start) / this->level_sstable_max_size_in_blocks_[level];
    #ifdef PRINT_CONTENT
    std::cout << "--> GetLBABitmapIndex() function: " << std::endl;
    std::cout << "    lba start: " << lba_start << std::endl;
    std::cout << "    level bitmap index: " << index << std::endl;
    #endif
    return index; 
}

uint64_t NoFDBSSTableAllocator::GetSpaceAvailableInFiles(const uint8_t &level) const{
    if(NoFDBConfig::level_sstable_max_count[level] < this->used_lbas_count_[level].load()){
        return 0;
    }
    return (NoFDBConfig::level_sstable_max_count[level] - this->used_lbas_count_[level].load());
}

uint64_t NoFDBSSTableAllocator::GetSpaceAvailable(const uint8_t &level) const{
    return this->free_lbas_count_.load();
}

uint64_t NoFDBSSTableAllocator::GetSpaceAvailableInBlocks(const uint8_t &level) const{
    return (GetSpaceAvailableInFiles(level) * this->level_sstable_max_size_in_blocks_[level]);
}

uint64_t NoFDBSSTableAllocator::GetSpaceAvailableInBytes(const uint8_t &level) const{
    return (GetSpaceAvailableInBlocks(level) * this->lba_size_);
}

uint64_t NoFDBSSTableAllocator::GetSpaceFilledInFiles(const uint8_t &level) const{
    return this->used_lbas_count_[level].load();
}

uint64_t NoFDBSSTableAllocator::GetSpaceFilledInBlocks(const uint8_t &level) const{
    return (GetSpaceFilledInFiles(level) * this->level_sstable_max_size_in_blocks_[level]);
}

uint64_t NoFDBSSTableAllocator::GetSpaceFilledInBytes(const uint8_t &level) const{
    return (GetSpaceFilledInBlocks(level) * this->lba_size_);
}

double NoFDBSSTableAllocator::GetSpaceAvailableFraction(const uint8_t &level) const{
    if(NoFDBConfig::level_sstable_max_count[level] < this->used_lbas_count_[level].load()){
        return 0.0;
    }
    return ((double)(NoFDBConfig::level_sstable_max_count[level] - this->used_lbas_count_[level].load()) / NoFDBConfig::level_sstable_max_count[level]);
}

double NoFDBSSTableAllocator::GetSpaceFilledFraction(const uint8_t &level) const{
    return (1.0 - GetSpaceAvailableFraction(level));
}

bool NoFDBSSTableAllocator::SpaceAvailable(const uint8_t &level) const{
    return (this->GetSpaceAvailable(level) > 0);
}

std::string NoFDBSSTableAllocator::DisplayAllocatorInfo(){
    std::ostringstream div;

    div << "\n" << std::setfill('=') << std::setw(30) << " LBA Space for SSTables " << std::setfill('=') << std::setw(10) << "\n" 
        << "block_size: " << this->lba_size_ << "\n"
        << "level_count: " << static_cast<unsigned int>(NoFDBConfig::level_count) << "\n"
        << "lba_space_range: [" << _lba_space_start << ", " << _lba_space_end << ")\n"
        << "lba_used_space_range: [" << _lba_space_start << ", " << this->lba_space_used_end_ << ")\n";
    // each level infos
    uint64_t level_lba_start = _lba_space_start;
    uint64_t map_index = 0;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++)
    {
        div << "Level " << static_cast<unsigned int>(i) << " info: \n"
            << "    sstable_size_in_blocks: " << this->level_sstable_max_size_in_blocks_[i] << "\n"
            << "    sstable_size_in_bytes: " << NoFDBConfig::level_sstable_max_size_in_bytes[i] << "\n"
            << "    max_sstable_count: " << NoFDBConfig::level_sstable_max_count[i] << "\n"
            << "    current_free_sstable_count: " << (NoFDBConfig::level_sstable_max_count[i] - this->used_lbas_count_[i].load()) << "\n"
            << "    current_level_bitmap: ";
        std::string level_bitmap_str = "";
        for (size_t j = 0; j < NoFDBConfig::level_sstable_max_count[i]; j++)
            level_bitmap_str += ('0' + this->lba_bitmap_[map_index++]);
        div << level_bitmap_str << "\n";
        div << "    level_lba_range: [" << level_lba_start 
                                        << ", " << level_lba_start + NoFDBConfig::level_sstable_max_count[i] * this->level_sstable_max_size_in_blocks_[i]
                                        << ")\n";
        level_lba_start += NoFDBConfig::level_sstable_max_count[i] * this->level_sstable_max_size_in_blocks_[i];                         
    }
    div << std::setfill('=') << std::setw(30) << " End " << std::setfill('=') << std::setw(10) << "\n";

    return div.str();
}

size_t NoFDBSSTableAllocator::GetAllignSizeInBytes(const size_t size_in_bytes) const{
    return ((size_in_bytes + this->lba_size_ - 1) / this->lba_size_) * this->lba_size_;
}

Status NoFDBSSTableAllocator::TransferAllocatedSSTableLevel(
    const uint8_t& level_out, const uint8_t& level_in) {
    Status status = Status::OK();
    NOFDB_LOG_INFO(
        "TransferAllocatedSSTableLevel begin, from level %lu to level %lu\n",
        level_out, level_in);
    if (level_out >= NoFDBConfig::level_count || level_in >= NoFDBConfig::level_count){
        NOFDB_LOG_ERROR("ERROR: Invalid level");
        return Status::Corruption();
    }
    this->used_lbas_count_[level_out].fetch_sub(1);
    this->used_lbas_count_[level_in].fetch_add(1);
    NOFDB_LOG_INFO("TransferAllocatedSSTableLevel end\n");
    return status;
}

Status NoFDBSSTableAllocator::MoveBlankBlock(const uint8_t& level_out,
                                             const uint8_t& level_in) {
    return TransferAllocatedSSTableLevel(level_out, level_in);
}

uint64_t NoFDBSSTableAllocator::GetIndexFromLbaOffset(uint64_t lba_offset){
    uint64_t index = 0;
    uint64_t lba_split_offset = _lba_space_start;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        for (uint64_t j = 0; j < NoFDBConfig::level_sstable_max_count[i]; j++){
            if(lba_split_offset == lba_offset){
                return index;
            }
            lba_split_offset += this->level_sstable_max_size_in_blocks_[i];
            index++;
        }
    }
}

uint64_t NoFDBSSTableAllocator::GetLbaOffsetFromIndex(uint64_t map_index) {
    uint64_t index = 0;
    uint64_t lba_split_offset = _lba_space_start;
    for (uint8_t i = 0; i < NoFDBConfig::level_count; i++){
        for (uint64_t j = 0; j < NoFDBConfig::level_sstable_max_count[i]; j++){
            if(index == map_index){
                return lba_split_offset;
            }
            lba_split_offset += this->level_sstable_max_size_in_blocks_[i];
            index++;
        }
    }
}
}  // namespace ROCKSDB_NAMESPACE
