#include "velox/services/media_packet_output_sink.hpp"
#include "velox/services/file_utils.hpp"
#include "velox/services/io_counters.hpp"

#ifdef VELOX_ENABLE_LIBAV

extern "C" {
#include <libavutil/error.h>
#include <libavutil/hash.h>
#include <libavutil/mem.h>
}

#include <chrono>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace fs = std::filesystem;

namespace {
int failures = 0;

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "FAIL: " << message << "\n";
        ++failures;
    }
}

std::string expectedSHA256(const std::string& data) {
    AVHashContext* hash = nullptr;
    if (av_hash_alloc(&hash, "sha256") < 0 || hash == nullptr) return {};
    av_hash_init(hash);
    av_hash_update(hash, reinterpret_cast<const unsigned char*>(data.data()), data.size());
    unsigned char digest[64]{};
    av_hash_final(hash, digest);
    av_free(hash);

    static constexpr char hex[] = "0123456789abcdef";
    std::string result;
    result.reserve(64);
    for (int i = 0; i < 32; ++i) {
        result.push_back(hex[digest[i] >> 4]);
        result.push_back(hex[digest[i] & 0x0f]);
    }
    return result;
}

fs::path uniquePath() {
    return fs::temp_directory_path() /
        ("velox_packet_sink_" + std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count()) + ".bin");
}

void removePath(const fs::path& path) {
    std::error_code ec;
    fs::remove(path, ec);
}

void testProgressIsThrottled() {
    const fs::path path = uniquePath();
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    std::vector<int64_t> progress;
    sink.setWriteProgressCallback([&](const fs::path&, int64_t bytes) {
        progress.push_back(bytes);
    });
    expect(sink.open(path, error), "progress throttle sink opens: " + error);

    auto* avio = sink.avio();
    const std::string chunk(32 * 1024, 'p');
    if (avio != nullptr) {
        // 32 MiB in 32 KiB writes: without throttling this invokes the
        // callback 1024 times. The 16 MiB byte threshold permits only the
        // first write, each threshold crossing, and at most the final value.
        for (int i = 0; i < 1024; ++i) {
            avio_write(avio, reinterpret_cast<const unsigned char*>(chunk.data()),
                       static_cast<int>(chunk.size()));
        }
    }
    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "progress throttle sink finalizes: " + error);
    expect(progress.size() <= 3,
           "progress callback is throttled (actual=" + std::to_string(progress.size()) + ")");
    expect(!progress.empty(), "progress callback emits at least one value");
    expect(progress.back() == result.output_size_bytes,
           "progress callback reports final output size");
    sink.close();
    removePath(path);
}

void testFinalizePropagatesAVIOFlushError() {
    const fs::path path = uniquePath();
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    expect(sink.open(path, error), "flush error sink opens: " + error);
    if (sink.avio() == nullptr) return;
    sink.avio()->error = AVERROR(EIO);
    velox::media::packet::PacketOutputSinkResult result;
    expect(!sink.finalize(result, error), "finalize rejects an AVIO flush error");
    expect(error.find("avio_flush") != std::string::npos,
           "finalize reports the AVIO flush failure");
    sink.close();
    removePath(path);
}

void testProgressFinalOffsetAlwaysEmitted() {
    const fs::path path = uniquePath();
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    std::vector<int64_t> progress;
    sink.setWriteProgressCallback([&](const fs::path&, int64_t bytes) {
        progress.push_back(bytes);
    });
    expect(sink.open(path, error), "final progress sink opens: " + error);

    const std::string chunk(1024 * 1024, 'f');
    if (auto* avio = sink.avio(); avio != nullptr) {
        avio_write(avio, reinterpret_cast<const unsigned char*>(chunk.data()),
                   static_cast<int>(chunk.size()));
        avio_write(avio, reinterpret_cast<const unsigned char*>(chunk.data()),
                   static_cast<int>(chunk.size()));
    }
    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "final progress sink finalizes: " + error);
    expect(progress.size() == 2,
           "finalize emits the sub-threshold final offset exactly once");
    expect(!progress.empty() && progress.back() == result.output_size_bytes,
           "final progress offset equals finalized size");
    sink.close();
    removePath(path);
}

void testProgressHighWatermarkNeverRegresses() {
    const fs::path path = uniquePath();
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    std::vector<int64_t> progress;
    sink.setWriteProgressCallback([&](const fs::path&, int64_t bytes) {
        progress.push_back(bytes);
    });
    expect(sink.open(path, error), "monotonic progress sink opens: " + error);

    const std::string megabyte(1024 * 1024, 'm');
    if (auto* avio = sink.avio(); avio != nullptr) {
        avio_write(avio, reinterpret_cast<const unsigned char*>(megabyte.data()),
                   static_cast<int>(megabyte.size()));
        for (int i = 0; i < 16; ++i) {
            avio_write(avio, reinterpret_cast<const unsigned char*>(megabyte.data()),
                       static_cast<int>(megabyte.size()));
        }
        expect(avio_seek(avio, 0, SEEK_SET) == 0,
               "progress monotonic test accepts backward seek");
        avio_write(avio, reinterpret_cast<const unsigned char*>(megabyte.data()),
                   static_cast<int>(megabyte.size()));
    }
    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "monotonic progress sink finalizes: " + error);
    for (size_t i = 1; i < progress.size(); ++i) {
        expect(progress[i - 1] <= progress[i],
               "progress high-watermark never regresses");
    }
    expect(!progress.empty() && progress.back() == result.output_size_bytes,
           "monotonic progress finishes at high-watermark");
    sink.close();
    removePath(path);
}

void testAppendOnlySHA() {
    const fs::path path = uniquePath();
    const std::string payload = "append-only packet output sink payload\n";
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    expect(sink.open(path, error), "append-only sink opens: " + error);

    auto* avio = sink.avio();
    expect(avio != nullptr, "append-only sink exposes AVIO context");
    if (avio != nullptr) {
        avio_write(avio,
            reinterpret_cast<const unsigned char*>(payload.data()),
            static_cast<int>(payload.size()));
    }

    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "append-only sink finalizes: " + error);
    expect(result.output_size_bytes == static_cast<int64_t>(payload.size()),
           "append-only size matches payload");
    expect(!result.backward_seek_seen, "append-only output has no backward seek");
    expect(result.backward_seek_count == 0 && result.backward_seek_bytes == 0,
           "append-only output reports zero backward seek telemetry");
    expect(result.sha256_valid, "append-only SHA is valid");
    expect(result.sha256 == expectedSHA256(payload), "append-only SHA matches final bytes");
    velox::services::resetIOCounters();
    velox::services::recordFileFsync(3);
    velox::services::recordOutputRename(2);
    velox::services::recordDirectoryFsync(4);
    expect(velox::services::ioCounters().file_fsync_ms.load() == 3,
           "file fsync timing is recorded");
    expect(velox::services::ioCounters().output_rename_ms.load() == 2,
           "rename timing is recorded");
    expect(velox::services::ioCounters().directory_fsync_ms.load() == 4,
           "directory fsync timing is recorded");
    velox::services::recordOutputBackwardSeek(5);
    velox::services::recordOutputBackwardSeek(7);
    expect(velox::services::ioCounters().output_backward_seek_count.load() == 2 &&
               velox::services::ioCounters().output_backward_seek_bytes.load() == 12,
           "output backward seek count and bytes are recorded");
    sink.close();
    std::error_code ec;
    fs::remove(path, ec);
}

void testBackwardSeekInvalidatesSHA() {
    const fs::path path = uniquePath();
    const std::string first = "first append block";
    const std::string second = "second append block";
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    expect(sink.open(path, error), "backward-seek sink opens: " + error);

    auto* avio = sink.avio();
    expect(avio != nullptr, "backward-seek sink exposes AVIO context");
    if (avio != nullptr) {
        avio_write(avio, reinterpret_cast<const unsigned char*>(first.data()),
                   static_cast<int>(first.size()));
        avio_flush(avio);
        expect(avio_seek(avio, 0, SEEK_SET) == 0,
               "backward seek is accepted by AVIO");
        avio_write(avio, reinterpret_cast<const unsigned char*>(second.data()),
                   static_cast<int>(second.size()));
    }

    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "backward-seek sink finalizes: " + error);
    expect(result.backward_seek_seen, "backward seek is reported");
    expect(result.backward_seek_count == 1 &&
               result.backward_seek_bytes == static_cast<int64_t>(first.size()),
           "one backward seek rewinds exactly the hashed prefix (count=" +
               std::to_string(result.backward_seek_count) + ", bytes=" +
               std::to_string(result.backward_seek_bytes) + ")");
    expect(!result.sha256_valid, "backward seek disables incremental SHA");
    expect(result.sha256.empty(), "invalid incremental SHA is not returned");
    sink.close();
    std::error_code ec;
    fs::remove(path, ec);
}

void testMultipleBackwardSeeksAccumulate() {
    const fs::path path = uniquePath();
    const std::string first = "first block";
    const std::string second = "bb";
    const std::string third = "cc";
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    expect(sink.open(path, error), "multi-seek sink opens: " + error);

    auto* avio = sink.avio();
    expect(avio != nullptr, "multi-seek sink exposes AVIO context");
    if (avio != nullptr) {
        avio_write(avio, reinterpret_cast<const unsigned char*>(first.data()),
                   static_cast<int>(first.size()));
        expect(avio_seek(avio, 0, SEEK_SET) == 0,
               "first backward seek is accepted by AVIO");
        avio_write(avio, reinterpret_cast<const unsigned char*>(second.data()),
                   static_cast<int>(second.size()));
        expect(avio_seek(avio, 0, SEEK_SET) == 0,
               "second backward seek is accepted by AVIO");
        avio_write(avio, reinterpret_cast<const unsigned char*>(third.data()),
                   static_cast<int>(third.size()));
    }

    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "multi-seek sink finalizes: " + error);
    expect(result.backward_seek_seen, "multi-seek output reports backward seeks");
    expect(!result.sha256_valid, "multi-seek output disables incremental SHA");
    expect(result.backward_seek_count == 2,
           "every backward seek is counted (actual=" +
               std::to_string(result.backward_seek_count) + ")");
    expect(result.backward_seek_bytes == static_cast<int64_t>(2 * first.size()),
           "backward seek bytes accumulate the rewind distance (actual=" +
               std::to_string(result.backward_seek_bytes) + ")");
    sink.close();
    std::error_code ec;
    fs::remove(path, ec);
}

void testAppendOnlyRejectsBackwardSeek() {
    const fs::path path = uniquePath();
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    expect(sink.open(path, error, velox::media::packet::PacketOutputSinkMode::AppendOnly),
           "append-only enforcement sink opens: " + error);
    auto* avio = sink.avio();
    expect(avio != nullptr, "append-only enforcement exposes AVIO context");
    if (avio != nullptr) {
        expect(avio->seekable == 0, "append-only enforcement disables AVIO seeking");
        const std::string payload = "append-only enforcement";
        avio_write(avio, reinterpret_cast<const unsigned char*>(payload.data()),
                   static_cast<int>(payload.size()));
        avio_flush(avio);
        expect(avio_seek(avio, 0, SEEK_SET) < 0,
               "append-only enforcement rejects backward seek");
    }
    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "append-only enforcement finalizes: " + error);
    expect(!result.backward_seek_seen && result.backward_seek_count == 0,
           "non-seekable AVIO rejects the seek before the sink write path");
    sink.close();
    removePath(path);
}
} // namespace

// DurabilityEvidence test: finalize() sets file_data_synced=true, and
// publishAtomic with evidence.file_data_synced=true skips the redundant
// file-level fsync while still performing the rename + directory fsync.
void testDurabilityEvidenceSkipsRedundantFsync() {
    const fs::path root = fs::temp_directory_path() /
        ("velox_durability_" + std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count()));
    std::error_code ec;
    fs::create_directories(root, ec);
    expect(!ec, "durability test directory can be created");
    if (ec) return;

    const fs::path partial = root / "output.partial.mp4";
    const fs::path target = root / "output.mp4";
    const std::string payload = "durability evidence test payload";

    // Write through the sink and finalize.
    velox::media::packet::PacketOutputSink sink;
    std::string error;
    expect(sink.open(partial, error), "durability sink opens: " + error);
    auto* avio = sink.avio();
    expect(avio != nullptr, "durability sink exposes AVIO context");
    if (avio != nullptr) {
        avio_write(avio, reinterpret_cast<const unsigned char*>(payload.data()),
                   static_cast<int>(payload.size()));
    }
    velox::media::packet::PacketOutputSinkResult result;
    expect(sink.finalize(result, error), "durability sink finalizes: " + error);
    expect(result.file_data_synced, "finalize signals file_data_synced=true");
    sink.close();

    // publishAtomic with evidence should skip the file fsync.
    velox::file::DurabilityEvidence evidence;
    evidence.file_data_synced = result.file_data_synced;
    bool durable = false;
    expect(velox::file::publishAtomic(partial, target, evidence, &error, &durable),
           "publishAtomic with evidence succeeds: " + error);
    expect(durable, "publishAtomic with evidence reports durable output");
    expect(fs::exists(target), "target exists after publishAtomic with evidence");
    expect(!fs::exists(partial), "partial removed after publishAtomic with evidence");
    expect(fs::file_size(target) == static_cast<uintmax_t>(payload.size()),
           "published file size matches payload");

    // publishAtomic WITHOUT evidence should still work (backward compat).
    // Create a new partial for this path.
    const fs::path partial2 = root / "output2.partial.mp4";
    const fs::path target2 = root / "output2.mp4";
    {
        std::ofstream ofs(partial2);
        ofs << payload;
    }
    expect(velox::file::publishAtomic(partial2, target2, &error, &durable),
           "publishAtomic without evidence still works: " + error);
    expect(durable, "publishAtomic without evidence reports durable output");
    expect(fs::exists(target2), "target2 exists after publishAtomic without evidence");

    // Cleanup.
    fs::remove_all(root, ec);
}

int main() {
    testFinalizePropagatesAVIOFlushError();
    testProgressIsThrottled();
    testProgressFinalOffsetAlwaysEmitted();
    testProgressHighWatermarkNeverRegresses();
    testAppendOnlySHA();
    testBackwardSeekInvalidatesSHA();
    testMultipleBackwardSeeksAccumulate();
    testAppendOnlyRejectsBackwardSeek();
    testDurabilityEvidenceSkipsRedundantFsync();
    std::cerr << "summary: fail=" << failures << "\n";
    return failures == 0 ? 0 : 1;
}

#endif
