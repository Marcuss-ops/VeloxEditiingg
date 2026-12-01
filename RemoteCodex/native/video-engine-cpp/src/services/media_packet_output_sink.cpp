#ifdef VELOX_ENABLE_LIBAV

#include "velox/services/media_packet_output_sink.hpp"
#include "velox/services/io_counters.hpp"

extern "C" {
#include <libavutil/error.h>
#include <libavutil/hash.h>
#include <libavutil/mem.h>
}

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sstream>
#include <cstdio>
#include <sys/stat.h>
#include <unistd.h>

namespace velox::media::packet {
namespace {
constexpr int kBufferSize = 32 * 1024;

// Write-progress callback throttle. The progressive-upload consumer only
// needs periodic safe-offset updates; emitting one JSON line per 32 KiB AVIO
// write chunk produced a stderr write+flush syscall per chunk and per-call
// string temporaries. The callback still fires immediately on the first
// write so the Go side can open the partial file early, then at most once
// per kProgressEmitMinBytes of new bytes or kProgressEmitMinInterval of
// wall time, whichever comes first.
constexpr int64_t kProgressEmitMinBytes = 16 * 1024 * 1024;
constexpr auto kProgressEmitMinInterval = std::chrono::milliseconds(250);
}

PacketOutputSink::~PacketOutputSink() { close(); }

bool PacketOutputSink::open(const std::filesystem::path& path, std::string& error,
                            PacketOutputSinkMode mode) {
    close();
    if (path.empty()) {
        error = "packet output sink requires a path";
        return false;
    }
    fd_ = ::open(path.c_str(), O_CREAT | O_TRUNC | O_RDWR, 0640);
    if (fd_ < 0) {
        error = "open packet output sink: " + std::string(std::strerror(errno));
        return false;
    }
    path_ = path;
    mode_ = mode;
    if (compute_sha256_) {
        AVHashContext* hash = nullptr;
        if (av_hash_alloc(&hash, "sha256") < 0 || hash == nullptr) {
            error = "av_hash_alloc(sha256) failed";
            close();
            return false;
        }
        sha_ = hash;
        av_hash_init(static_cast<AVHashContext*>(sha_));
    }
    using SeekCallback = int64_t (*)(void*, int64_t, int);
    const SeekCallback seekCallback = mode_ == PacketOutputSinkMode::AppendOnly
        ? nullptr : &PacketOutputSink::seekCallback;
    avio_ = avio_alloc_context(
        static_cast<unsigned char*>(av_malloc(kBufferSize)), kBufferSize, 1,
        this, nullptr, &PacketOutputSink::writeCallback,
        seekCallback);
    if (avio_ == nullptr) {
        error = "avio_alloc_context failed";
        close();
        return false;
    }
    avio_->seekable = mode_ == PacketOutputSinkMode::AppendOnly
        ? 0 : AVIO_SEEKABLE_NORMAL;
    // The production packet-copy path disables the duplicate hash and can
    // safely let AVIO coalesce small writes. Hash-enabled standalone callers
    // retain direct mode because exact backward-seek telemetry depends on the
    // callback seeing every logical write before a seek.
    avio_->direct = compute_sha256_ ? 1 : 0;
    return true;
}

#if LIBAVFORMAT_VERSION_MAJOR >= 62
int PacketOutputSink::writeCallback(void* opaque, const uint8_t* data, int size) {
#else
int PacketOutputSink::writeCallback(void* opaque, uint8_t* data, int size) {
#endif
    auto& sink = *static_cast<PacketOutputSink*>(opaque);
    if (size <= 0) return 0;
    if (sink.fd_ < 0) return AVERROR(EIO);

    const ssize_t written = ::pwrite(sink.fd_, data, static_cast<size_t>(size), sink.position_);
    if (written < 0) return AVERROR(errno);
    if (written != size) return AVERROR(EIO);

    if (sink.sha_ != nullptr && sink.append_only_ &&
        sink.position_ == sink.hashed_until_) {
        av_hash_update(static_cast<AVHashContext*>(sink.sha_), data, size);
        sink.hashed_until_ += size;
    } else if (sink.sha_ != nullptr) {
        // A rewrite makes the incremental digest invalid; finalization will
        // deliberately return sha256_valid=false and callers use the normal
        // canonical manifest hashing path.
        sink.append_only_ = false;
    }
    sink.position_ += size;
    sink.high_watermark_ = std::max(sink.high_watermark_, sink.position_);
    if (sink.writeProgressCb_) {
        // Emit high_watermark_ (not position_): the progressive upload
        // reads the file sequentially, so the safe offset is the maximum
        // position ever written, not the current write position which can
        // decrease on libavformat seeks (e.g. moov atom).
        const auto now = std::chrono::steady_clock::now();
        const bool bytes_threshold =
            sink.high_watermark_ - sink.progress_emitted_bytes_ >=
            kProgressEmitMinBytes;
        const bool time_threshold =
            sink.progress_emitted_once_ &&
            now - sink.last_progress_emit_ >= kProgressEmitMinInterval;
        if (!sink.progress_emitted_once_ || bytes_threshold || time_threshold) {
            sink.progress_emitted_bytes_ = sink.high_watermark_;
            sink.last_progress_emit_ = now;
            sink.progress_emitted_once_ = true;
            sink.writeProgressCb_(sink.path_, sink.high_watermark_);
        }
    }
    return size;
}

int64_t PacketOutputSink::seekCallback(void* opaque, int64_t offset, int whence) {
    auto& sink = *static_cast<PacketOutputSink*>(opaque);
    if (sink.fd_ < 0) return AVERROR(EIO);
    if ((whence & AVSEEK_SIZE) != 0) return sink.high_watermark_;
    whence &= ~AVSEEK_FORCE;
    int64_t next = 0;
    if (whence == SEEK_SET) next = offset;
    else if (whence == SEEK_CUR) next = sink.position_ + offset;
    else if (whence == SEEK_END) next = sink.high_watermark_ + offset;
    else return AVERROR(EINVAL);
    if (next < 0) return AVERROR(EINVAL);
    if (next < sink.position_) {
        if (sink.mode_ == PacketOutputSinkMode::AppendOnly) {
            // Fragmented MP4 is certified only when the underlying sink
            // makes rewrites impossible. Count the attempted violation for
            // diagnostics, then fail the AVIO operation closed.
            sink.backward_seek_seen_ = true;
            sink.append_only_ = false;
            ++sink.backward_seek_count_;
            sink.backward_seek_bytes_ += sink.position_ - next;
            services::recordOutputBackwardSeek(sink.position_ - next);
            return AVERROR(ESPIPE);
        }
        // Once hashing is invalidated, keep reporting the rewind against the
        // last hashed prefix for compatibility with the sink's historical
        // telemetry contract; otherwise use the current logical position.
        const int64_t rewind_base = sink.sha_ != nullptr &&
            next < sink.hashed_until_ ? sink.hashed_until_ : sink.position_;
        const int64_t rewound = rewind_base - next;
        sink.backward_seek_seen_ = true;
        if (sink.sha_ != nullptr && next < sink.hashed_until_) {
            sink.append_only_ = false;
        }
        ++sink.backward_seek_count_;
        sink.backward_seek_bytes_ += rewound;
        services::recordOutputBackwardSeek(rewound);
    }
    sink.position_ = next;
    return next;
}

bool PacketOutputSink::finalize(PacketOutputSinkResult& result, std::string& error) {
    result = PacketOutputSinkResult{};
    if (fd_ < 0) {
        error = "packet output sink is not open";
        return false;
    }
    if (finalized_) {
        error = "packet output sink already finalized";
        return false;
    }
    if (avio_ != nullptr) {
        avio_flush(avio_);
        if (avio_->error < 0) {
            error = "avio_flush packet output sink: " + std::to_string(avio_->error);
            return false;
        }
    }
    // A small final write can fall below both throttle thresholds. Publish it
    // before reporting success so the progressive consumer always observes
    // the finalized safe offset.
    if (writeProgressCb_ && high_watermark_ > progress_emitted_bytes_) {
        writeProgressCb_(path_, high_watermark_);
        progress_emitted_bytes_ = high_watermark_;
        last_progress_emit_ = std::chrono::steady_clock::now();
        progress_emitted_once_ = true;
    }
    if (::fsync(fd_) != 0) {
        error = "fsync packet output sink: " + std::string(std::strerror(errno));
        return false;
    }
    result.file_data_synced = true;
    struct stat st{};
    if (::fstat(fd_, &st) != 0) {
        error = "fstat packet output sink: " + std::string(std::strerror(errno));
        return false;
    }
    result.output_size_bytes = static_cast<int64_t>(st.st_size);
    result.backward_seek_seen = backward_seek_seen_;
    result.backward_seek_count = backward_seek_count_;
    result.backward_seek_bytes = backward_seek_bytes_;
    if (sha_ != nullptr && append_only_ && hashed_until_ == result.output_size_bytes) {
        uint8_t hex[65]{};
        av_hash_final_hex(static_cast<AVHashContext*>(sha_), hex, sizeof(hex));
        result.sha256 = reinterpret_cast<const char*>(hex);
        result.sha256_valid = true;
    }
    finalized_ = true;
    return true;
}

void PacketOutputSink::close() {
    if (avio_ != nullptr) {
        av_freep(&avio_->buffer);
        avio_context_free(&avio_);
    }
    if (sha_ != nullptr) {
        av_free(sha_);
        sha_ = nullptr;
    }
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
    path_.clear();
    position_ = 0;
    high_watermark_ = 0;
    hashed_until_ = 0;
    append_only_ = true;
    mode_ = PacketOutputSinkMode::Seekable;
    backward_seek_seen_ = false;
    backward_seek_count_ = 0;
    backward_seek_bytes_ = 0;
    finalized_ = false;
    progress_emitted_bytes_ = 0;
    last_progress_emit_ = {};
    progress_emitted_once_ = false;
}

} // namespace velox::media::packet

#endif
