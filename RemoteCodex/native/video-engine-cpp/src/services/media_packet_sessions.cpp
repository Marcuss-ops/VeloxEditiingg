#ifdef VELOX_ENABLE_LIBAV

#include "media_packet_pipeline_internal.hpp"

extern "C" {
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavutil/channel_layout.h>
#include <libavutil/version.h>
}

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace fs = std::filesystem;

namespace velox::media::packet {

namespace {

std::string channelLayoutName(const AVChannelLayout& layout) {
    char buffer[256]{};
    if (av_channel_layout_describe(&layout, buffer, sizeof(buffer)) >= 0) {
        return buffer;
    }
    return {};
}

bool rawAacContainer(const std::string& format_name) {
    std::string normalized;
    normalized.reserve(format_name.size());
    for (const char value : format_name) {
        normalized.push_back(static_cast<char>(
            std::tolower(static_cast<unsigned char>(value))));
    }
    return normalized == "aac" || normalized.find("adts") != std::string::npos ||
           normalized.find("latm") != std::string::npos ||
           normalized.find("loas") != std::string::npos;
}

bool packetContainsH264Idr(const AVCodecParameters* parameters,
                           const AVPacket* packet) {
    if (parameters == nullptr || packet == nullptr ||
        parameters->codec_id != AV_CODEC_ID_H264 || parameters->extradata == nullptr ||
        parameters->extradata_size < 5 || parameters->extradata[0] != 1 ||
        packet->data == nullptr || packet->size <= 0) {
        return false;
    }
    const int length_size = (parameters->extradata[4] & 0x03) + 1;
    if (length_size == 3) {
        return false;
    }
    int offset = 0;
    while (offset < packet->size) {
        if (packet->size - offset < length_size) {
            return false;
        }
        uint32_t nal_size = 0;
        for (int i = 0; i < length_size; ++i) {
            nal_size = (nal_size << 8) | packet->data[offset + i];
        }
        offset += length_size;
        if (nal_size == 0 || nal_size > static_cast<uint32_t>(packet->size - offset)) {
            return false;
        }
        const uint8_t nal_header = packet->data[offset];
        if ((nal_header & 0x80) == 0 && (nal_header & 0x60) != 0 &&
            (nal_header & 0x1f) == 5) {
            return true;
        }
        offset += static_cast<int>(nal_size);
    }
    return false;
}

} // namespace

InputSession* InputSessionRegistry::resolve(const fs::path& path, std::string& error) {
    const std::string key = path.lexically_normal().string();
    if (pending_opens_.find(key) != pending_opens_.end()) {
        return waitForPending(key, error);
    }
    auto existing = sessions_.find(key);
    if (existing != sessions_.end()) {
        if (!existing->second->demuxer().isOpen() &&
            !existing->second->open(path, error)) {
            return nullptr;
        }
        return existing->second.get();
    }
    auto session = std::make_unique<InputSession>();
    if (!session->open(path, error)) {
        return nullptr;
    }
    InputSession* result = session.get();
    sessions_.emplace(key, std::move(session));
    return result;
}

void InputSessionRegistry::retainUse(const fs::path& path) {
    ++remaining_uses_[path.lexically_normal().string()];
}

bool InputSessionRegistry::releaseUse(const fs::path& path) {
    const std::string key = path.lexically_normal().string();
    const auto use = remaining_uses_.find(key);
    if (use == remaining_uses_.end() || use->second == 0) return false;
    if (--use->second != 0) return true;
    remaining_uses_.erase(use);
    pending_opens_.erase(key);
    const auto session = sessions_.find(key);
    if (session != sessions_.end()) session->second->closeResources();
    return true;
}

InputSession* InputSessionRegistry::waitForPending(const std::string& key,
                                                    std::string& error) {
    const auto pending = pending_opens_.find(key);
    if (pending == pending_opens_.end()) {
        const auto existing = sessions_.find(key);
        return existing == sessions_.end() ? nullptr : existing->second.get();
    }
    const auto state = pending->second;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        state->ready.wait(lock, [&]() { return state->done; });
        if (!state->success) {
            error = state->error;
            return nullptr;
        }
    }
    // The session is now the sole reusable state. Retire the completed open
    // record so later resolves take the direct session lookup instead of
    // reacquiring this already-satisfied condition variable.
    pending_opens_.erase(pending);
    const auto existing = sessions_.find(key);
    if (existing == sessions_.end()) {
        error = "input session disappeared after background open: " + key;
        return nullptr;
    }
    return existing->second.get();
}

void InputSessionRegistry::joinOpenWorkers() {
    {
        std::lock_guard<std::mutex> lock(open_mutex_);
        open_stopping_ = true;
    }
    open_ready_.notify_all();
    for (auto& worker : open_workers_) {
        if (worker.joinable()) worker.join();
    }
    open_workers_.clear();
}

void InputSessionRegistry::openWorker() {
    while (true) {
        OpenTask task;
        {
            std::unique_lock<std::mutex> lock(open_mutex_);
            open_ready_.wait(lock, [this]() {
                return open_stopping_ || !open_tasks_.empty();
            });
            if (open_tasks_.empty()) {
                if (open_stopping_) return;
                continue;
            }
            task = std::move(open_tasks_.front());
            open_tasks_.pop_front();
        }

        std::string task_error;
        const bool success = task.session->open(
            task.request.path, task_error, task.request.metadata_certified);
        {
            std::lock_guard<std::mutex> lock(task.state->mutex);
            task.state->success = success;
            task.state->error = std::move(task_error);
            task.state->done = true;
        }
        task.state->ready.notify_all();
    }
}

InputSessionRegistry::~InputSessionRegistry() {
    joinOpenWorkers();
}

bool InputSession::open(const fs::path& path, std::string& error,
                        bool metadata_certified) {
    if (demuxer_.isOpen()) {
        if (path_ == path) {
            return true;
        }
        demuxer_.close();
        keyframe_decisions_.clear();
    }
    if (!demuxer_.open(path, error, metadata_certified)) {
        return false;
    }
    path_ = path;
    return true;
}

void InputSession::closeResources() {
    demuxer_.close();
    path_.clear();
    keyframe_decisions_.clear();
}

FinalAudioMetadata InputSession::finalAudioMetadata(int stream_index) const {
    FinalAudioMetadata metadata;
    if (!demuxer_.isOpen()) return metadata;
    const AVStream* stream = demuxer_.stream(stream_index);
    if (stream == nullptr || stream->codecpar == nullptr ||
        stream->codecpar->codec_type != AVMEDIA_TYPE_AUDIO) {
        return metadata;
    }

    const AVCodecParameters* parameters = stream->codecpar;
    metadata.codec = avcodec_get_name(parameters->codec_id);
    metadata.sample_rate = parameters->sample_rate;
#if LIBAVUTIL_VERSION_MAJOR >= 57
    metadata.channels = parameters->ch_layout.nb_channels;
    if (parameters->ch_layout.nb_channels > 0 &&
        parameters->ch_layout.order != AV_CHANNEL_ORDER_UNSPEC) {
        metadata.channel_layout = channelLayoutName(parameters->ch_layout);
    }
#else
    metadata.channels = parameters->channels;
    if (parameters->channel_layout != 0) {
        char buffer[64]{};
        av_get_channel_layout_string(
            buffer, sizeof(buffer), parameters->channels, parameters->channel_layout);
        metadata.channel_layout = buffer;
    }
#endif
    if (const AVFormatContext* context = demuxer_.raw();
        context != nullptr && context->iformat != nullptr &&
        context->iformat->name != nullptr) {
        metadata.format_name = context->iformat->name;
    }
    if (validTimestamp(stream->duration)) {
        const double duration = static_cast<double>(stream->duration) *
            av_q2d(stream->time_base);
        if (std::isfinite(duration) && duration > 0.0) {
            metadata.duration_seconds = duration;
            metadata.duration_verified = true;
        }
    }
    if (validTimestamp(stream->start_time)) {
        const double start_time = static_cast<double>(stream->start_time) *
            av_q2d(stream->time_base);
        if (std::isfinite(start_time)) {
            metadata.start_time_seconds = start_time;
            metadata.start_time_verified = true;
        }
    }
    metadata.extradata_verified = parameters->extradata_size > 0 &&
        parameters->extradata != nullptr;
    metadata.container_verified = !rawAacContainer(metadata.format_name);
    metadata.metadata_verified =
        !metadata.codec.empty() && metadata.sample_rate > 0 && metadata.channels > 0 &&
        !metadata.channel_layout.empty() && metadata.duration_verified &&
        std::isfinite(metadata.duration_seconds) && metadata.duration_seconds > 0.0 &&
        metadata.start_time_verified && std::isfinite(metadata.start_time_seconds);
    return metadata;
}

bool InputSession::seekToTimestampUs(int stream_index, int64_t timestamp_us,
                                     std::string& error) {
    return demuxer_.seekToTimestampUs(stream_index, timestamp_us, error);
}

bool InputSession::sourceWindowStartsOnKeyframe(int input_stream_index,
                                                int64_t source_in_us,
                                                std::string& error) {
    if (source_in_us < 0) {
        error = "copy-only source_in_us must be non-negative";
        return false;
    }
    const auto cache_key = std::make_pair(input_stream_index, source_in_us);
    const auto cached = keyframe_decisions_.find(cache_key);
    if (cached != keyframe_decisions_.end()) {
        if (!cached->second.empty()) {
            error = cached->second;
        }
        return cached->second.empty();
    }
    if (!demuxer_.isOpen()) {
        error = "input session is not open";
        return false;
    }
    if (input_stream_index < 0 ||
        static_cast<unsigned int>(input_stream_index) >= demuxer_.raw()->nb_streams) {
        error = "stream index is invalid for " + path_.string();
        return false;
    }
    const AVStream* input_stream = demuxer_.stream(input_stream_index);
    if (input_stream == nullptr || input_stream->codecpar == nullptr ||
        input_stream->codecpar->codec_type != AVMEDIA_TYPE_VIDEO) {
        error = "requested keyframe stream is missing from " + path_.string();
        return false;
    }
    if (!demuxer_.seekToTimestampUs(input_stream_index, source_in_us, error)) {
        return false;
    }

    const int64_t source_start = validTimestamp(input_stream->start_time)
        ? input_stream->start_time : 0;
    AVPacket* packet = av_packet_alloc();
    if (packet == nullptr) {
        error = "av_packet_alloc failed while checking keyframe alignment";
        return false;
    }
    bool found = false;
    bool eof = false;
    std::string rejection = "copy-only source window must start on an exact video keyframe: " +
        path_.string() + " source_in_us=" + std::to_string(source_in_us);
    std::string read_error;
    while (!eof) {
        if (!demuxer_.readFrame(*packet, eof, read_error)) {
            error = "av_read_frame(" + path_.string() +
                ") while checking keyframe alignment: " + read_error;
            av_packet_free(&packet);
            return false;
        }
        if (eof) {
            break;
        }
        if (packet->stream_index == input_stream_index &&
            (packet->flags & AV_PKT_FLAG_KEY) != 0) {
            const int64_t packet_us = relativeTimestamp(
                packet->pts != AV_NOPTS_VALUE ? packet->pts : packet->dts,
                source_start, input_stream->time_base);
            if (packet_us == source_in_us) {
                found = packetContainsH264Idr(input_stream->codecpar, packet);
                av_packet_unref(packet);
                if (!found) {
                    rejection = "copy-only source window must start on an H.264 IDR access unit: " +
                        path_.string() + " source_in_us=" + std::to_string(source_in_us);
                }
                break;
            }
        }
        av_packet_unref(packet);
    }
    av_packet_free(&packet);
    keyframe_decisions_[cache_key] = found ? std::string{} : rejection;
    if (!found) {
        error = rejection;
    }
    return found;
}

void InputSessionRegistry::preopenAsync(OpenRequest request) {
    constexpr std::size_t k_open_workers = 2;
    const std::string key = request.path.lexically_normal().string();
    if (pending_opens_.find(key) != pending_opens_.end()) return;
    auto existing = sessions_.find(key);
    if (existing != sessions_.end() && existing->second->demuxer().isOpen()) return;
    // Reuse a tiny attempt-scoped pool: look-ahead can overlap video and
    // audio opens without creating a thread per path or joining at a segment
    // boundary. The registry drains queued opens before the pool is destroyed.
    if (open_workers_.empty()) {
        open_workers_.reserve(k_open_workers);
        for (std::size_t i = 0; i < k_open_workers; ++i) {
            open_workers_.emplace_back([this]() { openWorker(); });
        }
    }

    InputSession* session_ptr = nullptr;
    if (existing != sessions_.end()) {
        session_ptr = existing->second.get();
    } else {
        auto session = std::make_unique<InputSession>();
        session_ptr = session.get();
        sessions_.emplace(key, std::move(session));
    }
    auto state = std::make_shared<OpenState>();
    pending_opens_.emplace(key, state);
    {
        std::lock_guard<std::mutex> lock(open_mutex_);
        open_tasks_.push_back(OpenTask{std::move(request), session_ptr, std::move(state)});
    }
    open_ready_.notify_one();
}

} // namespace velox::media::packet

#endif // VELOX_ENABLE_LIBAV
