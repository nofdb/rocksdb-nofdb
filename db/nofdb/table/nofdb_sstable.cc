#include "db/nofdb/table/nofdb_sstable.h"
#include "db/nofdb/table/nofdb_sstable_builder.h"
#include "db/nofdb/space/nofdb_sstable_allocator.h"
#include "db/nofdb/table/nofdb_l0_sstable.h"
#include "db/nofdb/table/nofdb_ln_sstable.h"

namespace ROCKSDB_NAMESPACE
{

/** definations of some functions */

NoFDBSSTable::NoFDBSSTable(const node_id_t &whoami, const NOF_LOG_NAMESPACE::DeviceInfo& info, 
                           NoFDBSSTableAllocator* sstable_allocator)
                           : lba_size_(info.lba_size), max_xfer_size_(info.max_size_for_single_append), _flush_write_bytes(0), _compaction_write_bytes(0)
{
    this->nof_client_ = new NoFClient(whoami, true);
    this->sstable_allocator_ = sstable_allocator;
    this->sstable_allocator_->Ref();
}

NoFDBSSTable::~NoFDBSSTable() 
{
    delete this->nof_client_;
    this->nof_client_ = nullptr;
    // Allocator will be deleted automatically
    this->sstable_allocator_->Unref();
}

Status NoFDBSSTable::DeleteSSTable(const uint8_t &level, const SSMetaData &meta)
{
    // level == meta.level
    assert(level == meta.level);

    std::pair<uint64_t, uint64_t> to_delete_lba_range;
    to_delete_lba_range.first = meta.LBAInfo.lba_start_;
    to_delete_lba_range.second = meta.LBAInfo.lba_end_;

    return this->sstable_allocator_->CollectSSTableAddr(level, to_delete_lba_range);
}

Status NoFDBSSTable::DoWrite(const std::pair<uint64_t, uint64_t> &lba_max_range, uint64_t &lba_offset, 
                            const char* data, const size_t data_size, bool is_async,
                            bool is_batch_flush, std::vector<NoFIORequest*>* batch_ios,
                            bool is_submit, NoFIOEngineSource source){
    Status s = Status::OK();
    if(is_batch_flush){
        if(batch_ios == nullptr){
            NOFDB_LOG_ERROR("ERROR: batch_ios can't be nullptr while is_batch_flush is true\n");
        }
        lba_offset = 0;
        size_t data_size_alligned = this->sstable_allocator_->GetAllignSizeInBytes(data_size);
        uint64_t data_size_in_blocks = data_size_alligned / this->lba_size_;

        if (data_size_in_blocks > lba_max_range.second - lba_max_range.first){
            NOFDB_LOG_ERROR("ERROR: Invalid content data size, need_space: %lu, have_space: %lu\n", data_size_in_blocks, lba_max_range.second - lba_max_range.first);
            return Status::Corruption();
        }
        if (data_size_alligned <= this->max_xfer_size_){
            NoFIORequest* batch_io = new NoFIORequest;
            batch_io->buffer = spdk_dma_zmalloc(data_size_alligned, this->lba_size_, NULL);
            memcpy(batch_io->buffer, data, data_size);
            batch_io->offset = lba_max_range.first * this->lba_size_;
            batch_io->len = data_size_alligned;
            batch_io->source = source;
            std::vector<NoFIORequest> batch_submit;
            batch_submit.push_back(*batch_io);
            batch_ios->push_back(batch_io);
            this->nof_client_->submit_local_replicated_write_batch(batch_submit);
        }else{
            size_t dma_buffer_size = this->max_xfer_size_;
            
            size_t has_written_size = 0;
            while (has_written_size < data_size){
                NoFIORequest* batch_io = new NoFIORequest;
                batch_io->buffer = spdk_dma_zmalloc(dma_buffer_size, this->lba_size_, NULL);
                if (has_written_size + dma_buffer_size < data_size_alligned){
                    memcpy(batch_io->buffer, data + has_written_size, dma_buffer_size);
                    batch_io->offset = lba_max_range.first * this->lba_size_ + has_written_size;
                    batch_io->len = dma_buffer_size;
                    batch_io->source = source;
                    std::vector<NoFIORequest> batch_submit;
                    batch_submit.push_back(*batch_io);
                    batch_ios->push_back(batch_io);
                    this->nof_client_->submit_local_replicated_write_batch(batch_submit);
                    has_written_size += dma_buffer_size;
                }else{
                    size_t last_write_size = data_size_alligned - has_written_size;
                    memcpy(batch_io->buffer, data + has_written_size, data_size - has_written_size);
                    batch_io->offset = lba_max_range.first * this->lba_size_ + has_written_size;
                    batch_io->len = last_write_size;
                    batch_io->source = source;
                    std::vector<NoFIORequest> batch_submit;
                    batch_submit.push_back(*batch_io);
                    batch_ios->push_back(batch_io);
                    this->nof_client_->submit_local_replicated_write_batch(batch_submit);
                    has_written_size += last_write_size;
                }
            }
        }
        lba_offset = data_size_in_blocks;
        if(is_submit){
            NOFDB_LOG_INFO("Submit batch_ios start\n");
            uint64_t batch_ios_size = batch_ios->size();
            for(uint64_t i = 0; i < batch_ios_size; i++){
                NOFDB_LOG_INFO("INFO: batch_io %lu, buffer_addr %p, offset %lu, length %lu\n", i, (*batch_ios)[i]->buffer, (*batch_ios)[i]->offset, (*batch_ios)[i]->len);
            }
            this->nof_client_->wait_local_batch();
            NOFDB_LOG_INFO("Submit batch_ios end\n");
        }
    }else{
        #ifdef TEST_GET
        std::cout << "to-write data: " << std::endl;
        for (size_t i = 0; i < data_size; i++)
            std::cout << data[i];
        std::cout << std::endl;
        std::cout << "to-write data size: " << data_size << std::endl;
        #endif
        
        // clear lba_offset
        lba_offset = 0;
    
        // alligned?
        size_t data_size_alligned = this->sstable_allocator_->GetAllignSizeInBytes(data_size);
        uint64_t data_size_in_blocks = data_size_alligned / this->lba_size_;
    
        // check validable
        if (data_size_in_blocks > lba_max_range.second - lba_max_range.first){
            NOFDB_LOG_ERROR("ERROR: Invalid content data size, need_space: %lu, have_space: %lu\n", data_size_in_blocks, lba_max_range.second - lba_max_range.first);
            return Status::Corruption();
        }
    
        #ifdef PRINT_CONTENT
        std::cout << "--> DoWrite() function: " << std::endl
                  << "    lba_max_range: [" << lba_max_range.first << ", " << lba_max_range.second << ")\n"
                  << "    content_size (bytes): " << data_size << std::endl
                  << "    lba_offset: " << lba_offset << std::endl;
        #endif
    
        /** nof 存在传输大小限制，判断是否需要多次提交 */
    
        if (data_size_alligned <= this->max_xfer_size_){
            // 小于传输限制，直接传
            // 这里存在缓冲区到 spdk malloc 的拷贝，考虑直接在分配的内存当缓冲区，但回收较麻烦
            void *spdk_buffer = spdk_dma_zmalloc(data_size_alligned, this->lba_size_, NULL);
            memset(spdk_buffer, 0, data_size_alligned);
            // data's size in bytes may smaller than data alligned size, 
            // so only copy data_size bytes to spdk_buffer
            memcpy(spdk_buffer, data, data_size);
            // 起始地址为字节地址，长度为字节长度
            s = this->DoWriteSPDK(lba_max_range.first * this->lba_size_, spdk_buffer, data_size_alligned, true, source);
            if (!s.ok()){
                NOFDB_LOG_ERROR("ERROR: DoWriteSPDK Async failed\n");
                return s;
            }
        }else{
            // 大于传输限制，需要分多次传输
            // 最后一次异步，前面 n 次均为同步
    
            // 这里存在缓冲区到 spdk malloc 的拷贝
            // dma 区域重用、设置好固定的 dma 区域大小（为最大传输大小）
            size_t dma_buffer_size = this->max_xfer_size_;
            void *spdk_buffer = spdk_dma_zmalloc(dma_buffer_size, this->lba_size_, NULL);
            //memset(spdk_buffer, 0, dma_buffer_size);
            
            // 开始切割
            size_t has_written_size = 0;  // in bytes
            while (has_written_size < data_size){
                memset(spdk_buffer, 0, dma_buffer_size);
                // 非最后一次传输，采用同步写
                if (has_written_size + dma_buffer_size < data_size_alligned){
                    memcpy(spdk_buffer, data + has_written_size, dma_buffer_size);
                    // 同步写，起始地址为字节地址，长度为字节长度
                    s = this->DoWriteSPDK(lba_max_range.first * this->lba_size_ + has_written_size, spdk_buffer, dma_buffer_size, false, source);
                    if (!s.ok()){
                        NOFDB_LOG_ERROR("ERROR: DoWriteSPDK Direct failed\n");
                        return s;
                    }
                    // forward
                    has_written_size += dma_buffer_size;
                }else{ // 最后一次传输，异步写
                    size_t last_write_size = data_size_alligned - has_written_size;
                    memcpy(spdk_buffer, data + has_written_size, data_size - has_written_size);
                    // 异步写，起始地址为字节地址，长度为字节长度
                    s = this->DoWriteSPDK(lba_max_range.first * this->lba_size_ + has_written_size, spdk_buffer, last_write_size, true, source);
                    if (!s.ok()){
                        NOFDB_LOG_ERROR("ERROR: DoWriteSPDK Async failed\n");
                        return s;
                    }
                    // forward
                    has_written_size += last_write_size;
                }
            }
        }
    
        // at last, modify meta.LBAInfo.lba_offset
        lba_offset = data_size_in_blocks;
    
        // do not collect spdk dma memory here    
    }
    return s;
}

// Status NoFDBSSTable::DoWrite(const std::pair<uint64_t, uint64_t> &lba_max_range, uint64_t &lba_offset, 
//     const char* data, const size_t data_size, bool is_async)
// {
//     #ifdef TEST_GET
//     std::cout << "to-write data: " << std::endl;
//     for (size_t i = 0; i < data_size; i++)
//     std::cout << data[i];
//     std::cout << std::endl;
//     std::cout << "to-write data size: " << data_size << std::endl;
//     #endif

//     Status s = Status::OK();

//     // clear lba_offset
//     lba_offset = 0;

//     // alligned?
//     size_t data_size_alligned = this->sstable_allocator_->GetAllignSizeInBytes(data_size);
//     uint64_t data_size_in_blocks = data_size_alligned / this->sstable_allocator_->GetLbaSize();

//     // modify meta.LBAInfo.lba_offset
//     lba_offset = data_size_in_blocks;

//     // check validable
//     if (data_size_in_blocks > lba_max_range.second - lba_max_range.first)
//     {
//         NOFDB_LOG_ERROR("ERROR: Invalid content data size\n");
//         return Status::Corruption();
//     }

//     #ifdef PRINT_CONTENT
//     std::cout << "--> DoWrite() function: " << std::endl
//     << "    lba_max_range: [" << lba_max_range.first << ", " << lba_max_range.second << ")\n"
//     << "    content_size (bytes): " << data_size << std::endl
//     << "    lba_offset: " << lba_offset << std::endl;
//     #endif

//     int write_finished = 0;

//     // 这里存在缓冲区到 spdk malloc 的拷贝，考虑直接在分配的内存当缓冲区，但回收较麻烦
//     void *spdk_buffer = spdk_dma_zmalloc(data_size_alligned, NoFDBConfig::lba_size, NULL);
//     memset(spdk_buffer, 0, data_size_alligned);
//     // data's size in bytes may smaller than data alligned size, 
//     // so only copy data_size bytes to spdk_buffer
//     memcpy(spdk_buffer, data, data_size);
//     // wrap AsyncWriteCtx
//     AsyncWriteCtx *async_write_ctx = new AsyncWriteCtx(spdk_buffer, &write_finished);
//     // invoke async write interface
//     // 起始地址为字节地址，长度为字节长度
//     int res = this->nof_client_->submit_background_replicated_write<CompleteFunction, AsyncWriteCtx*>(lba_max_range.first * NoFDBConfig::lba_size, data_size_alligned, spdk_buffer, WriteComplete, async_write_ctx);
//     if (res)
//     {
//         s = Status::Corruption();
//         return s;
//     }
//     // 这里 data 应该不在这里回收

//     if (!is_async)
//     {
//         while (!write_finished){
//             usleep(100);
//         }
//     }

//     return s;
// }

Status NoFDBSSTable::DoWriteSPDK(const uint64_t lba_start_in_bytes, 
                                    void *spdk_buffer,  
                                    const size_t size_alligned, bool is_async,
                                    NoFIOEngineSource source)
{
    Status s = Status::OK();
    
    int write_finished = 0;
    // wrap AsyncWriteCtx
    AsyncWriteCtx *async_write_ctx = nullptr;
    if (is_async)
        async_write_ctx = new AsyncWriteCtx(spdk_buffer, nullptr);
    else
        async_write_ctx = new AsyncWriteCtx(spdk_buffer, &write_finished);
    // invoke async write interface
    // 起始地址为字节地址，长度为字节长度
    int res = this->nof_client_->submit_background_replicated_write<CompleteFunction, AsyncWriteCtx*>(
        lba_start_in_bytes, size_alligned, spdk_buffer, WriteComplete, async_write_ctx,
        source);
    if (res)
        s = Status::Corruption();
    // if non-async, then block itself until finished
    if (!is_async)
    {
        while (!write_finished){
            usleep(60);
        }
    }
    
    return s;
}


Status NoFDBSSTable::DoRead(const std::pair<uint64_t, uint64_t> &lba_max_range, const uint64_t &lba_offset, 
                            char* data, bool is_async, NoFIOEngineSource source)
{
    Status s = Status::OK();

    #ifdef PRINT_CONTENT
    std::cout << "--> DoRead() function: " << std::endl
              << "    lba_max_range: [" << lba_max_range.first << ", " << lba_max_range.second << ")\n"
              << "    lba_offset: " << lba_offset << std::endl;
    #endif

    /** nof 存在传输大小限制，判断是否需要多次提交 */
    
    size_t data_size_alligned = lba_offset * this->lba_size_;
    void *spdk_buffer = nullptr;
    if (data_size_alligned <= this->max_xfer_size_)
    {
        // 小于传输限制，直接传
        // 这里存在 spdk malloc 到缓冲区的拷贝，考虑直接在分配的内存当缓冲区，但回收较麻烦
        spdk_buffer = spdk_dma_zmalloc(data_size_alligned, this->lba_size_, NULL);
        memset(spdk_buffer, 0, data_size_alligned);
        // 起始地址为字节地址，长度为字节长度
        s = this->DoReadSPDK(lba_max_range.first * this->lba_size_, spdk_buffer, data_size_alligned, 
                             data, false, source);
        if (!s.ok())
        {
            NOFDB_LOG_ERROR("ERROR: DoReadSPDK Direct failed\n");
            return s;
        }
    }
    else
    {
        // 大于传输限制，需要分多次传输
        // n 次均为同步

        size_t dma_buffer_size = this->max_xfer_size_;
        spdk_buffer = spdk_dma_zmalloc(dma_buffer_size, this->lba_size_, NULL);
        memset(spdk_buffer, 0, dma_buffer_size);

        // 开始切割
        size_t has_read_size = 0; // in bytes
        while (has_read_size < data_size_alligned)
        {
            size_t remain_read_size = data_size_alligned - has_read_size;
            size_t to_read_size = (remain_read_size < dma_buffer_size) ? remain_read_size : dma_buffer_size;
            // non-async
            s = this->DoReadSPDK(lba_max_range.first * this->lba_size_ + has_read_size, spdk_buffer, to_read_size, 
                                 data + has_read_size, false, source);
            if (!s.ok())
            {
                NOFDB_LOG_ERROR("ERROR: DoReadSPDK Direct failed\n");
                return s;
            }

            // forward
            has_read_size += to_read_size;
            // reset spdk buffer
            memset(spdk_buffer, 0, dma_buffer_size);
        }
    }

    // remember to collect spdk dma memory
    spdk_dma_free(spdk_buffer);

    return s;
}

// Status NoFDBSSTable::DoRead(const std::pair<uint64_t, uint64_t> &lba_max_range, const uint64_t &lba_offset, 
//     char* data, bool is_async){
//     Status s = Status::OK();

//     #ifdef PRINT_CONTENT
//     std::cout << "--> DoRead() function: " << std::endl
//     << "    lba_max_range: [" << lba_max_range.first << ", " << lba_max_range.second << ")\n"
//     << "    lba_offset: " << lba_offset << std::endl;
//     #endif

//     int read_finished = 0;

//     // 这里存在 spdk malloc 到缓冲区的拷贝，考虑直接在分配的内存当缓冲区，但回收较麻烦
//     void* spdk_buffer = spdk_dma_zmalloc(lba_offset * NoFDBConfig::lba_size, NoFDBConfig::lba_size, NULL);
//     memset(spdk_buffer, 0, lba_offset * NoFDBConfig::lba_size);
//     // wrap AsyncReadCtx
//     AsyncReadCtx *async_read_ctx = new AsyncReadCtx(data, spdk_buffer, lba_offset * NoFDBConfig::lba_size, &read_finished);
//     // invoke async read interface
//     // 起始地址为字节地址，长度为字节长度
//     int res = this->nof_client_->submit_background_read<CompleteFunction, AsyncReadCtx*>(lba_max_range.first * NoFDBConfig::lba_size, lba_offset * NoFDBConfig::lba_size, spdk_buffer, ReadComplete, async_read_ctx);
//     if (res)
//     {
//         s = Status::Corruption();
//         return s;
//     }

//     if (!is_async)
//     {
//         while (!read_finished){
//             usleep(100);
//         }
//     }
//     return s;
// }


Status NoFDBSSTable::DoReadSPDK(const uint64_t lba_start_in_bytes, 
                                void *spdk_buffer, 
                                const size_t size_alligned, 
                                char *data, 
                                bool is_async,
                                NoFIOEngineSource source)
{
    Status s = Status::OK();
    
    int read_finished = 0;
    // wrap AsyncReadCtx
    AsyncReadCtx *async_read_ctx = nullptr;
    if (is_async)
        async_read_ctx = new AsyncReadCtx(data, spdk_buffer, size_alligned, nullptr);
    else
        async_read_ctx = new AsyncReadCtx(data, spdk_buffer, size_alligned, &read_finished);
    // invoke async read interface
    // 起始地址为字节地址，长度为字节长度
    int res = this->nof_client_->submit_background_read<CompleteFunction, AsyncReadCtx*>(
        lba_start_in_bytes, size_alligned, spdk_buffer, ReadComplete, async_read_ctx,
        source);
    if (res)
        s = Status::Corruption();
    // if non-async, then block itself until finished
    if (!is_async)
    {
        // 阻塞，直到完成
        while (!read_finished){
            usleep(60);
        }
    }

    return s;
}

void WriteComplete(void *async_ctx, NoFOpAck r)
{
    auto async_write_ctx = static_cast<AsyncWriteCtx*>(async_ctx);
    // 修改 finished 标志
    if (r == NoFOpAck::Succeeded)
    {
        if (async_write_ctx->finished_ != nullptr)
        {
            #ifdef PRINT_CONTENT
            std::cout << std::endl << "**** write succeeded, ";
            #endif
            *(async_write_ctx->finished_) = 1;
        }
    }
    else
    {
        if (async_write_ctx->finished_ != nullptr)
        {
            #ifdef PRINT_CONTENT
            std::cout << std::endl << "**** write failed, ";
            #endif
            *(async_write_ctx->finished_) = -1;
        }
    }

    #ifdef PRINT_CONTENT
    if (async_write_ctx->finished_ != nullptr)
        std::cout << "write_finished: " << *(async_write_ctx->finished_) << std::endl << std::endl;
    #endif

    // clear
    // 异步写完即回收 dma，同步不回收，上层重用
    if (async_write_ctx->finished_ == nullptr)
        spdk_dma_free(async_write_ctx->spdk_buffer_);
    async_write_ctx->spdk_buffer_ = nullptr;
    delete async_write_ctx;
}

void ReadComplete(void *async_ctx, NoFOpAck r)
{
    auto async_read_ctx = static_cast<AsyncReadCtx*>(async_ctx);
    // 缓冲区拷贝
    memcpy(async_read_ctx->data_, async_read_ctx->spdk_buffer_, async_read_ctx->size_in_bytes_);

    #ifdef TEST_GET
    std::cout << "has-read data: " << std::endl;
    for (size_t i = 0; i < async_read_ctx->size_in_bytes_; i++)
        std::cout << async_read_ctx->data_[i];
    std::cout << std::endl;
    std::cout << "has-read data size: " << async_read_ctx->size_in_bytes_ << std::endl;
    #endif

    // 修改 finished 标志
    if (r == NoFOpAck::Succeeded)
    {
        if (async_read_ctx->finished_ != nullptr)
        {
            #ifdef PRINT_CONTENT
            std::cout << std::endl << "**** read succeeded, ";
            #endif
            *(async_read_ctx->finished_) = 1;
        }
    }
    else
    {
        if (async_read_ctx->finished_ != nullptr)
        {
            #ifdef PRINT_CONTENT
            std::cout << std::endl << "**** read failed, ";
            #endif
            *(async_read_ctx->finished_) = -1;
        }
    }

    #ifdef PRINT_CONTENT
    if (async_read_ctx->finished_ != nullptr)
        std::cout << "read_finished: " << *(async_read_ctx->finished_) << std::endl << std::endl;
    #endif
    
    // clear
    async_read_ctx->data_ = nullptr;
    async_read_ctx->spdk_buffer_ = nullptr;
    delete async_read_ctx;
}


}
