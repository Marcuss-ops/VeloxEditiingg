#ifdef VELOX_ENABLE_LIBAV

#include "velox/services/media_packet_cursors.hpp"
#include "velox/services/segment_execution_libav.hpp"

#include <algorithm>
#include <utility>

namespace velox::media::packet {
namespace {

bool prepareSegment(CursorSegment& segment, std::string& error) {
    if (segment.validated) return true;
    if (segment.session == nullptr) {
        if (segment.registry == nullptr) {
            error = "cursor has no input session for " + segment.path;
            return false;
        }
        segment.session = segment.registry->resolve(segment.path, error);
        if (segment.session == nullptr) return false;
    }
    if (segment.stream_index < 0) {
        if (segment.media_type == AVMEDIA_TYPE_UNKNOWN) {
            error = "cursor has no media type for " + segment.path;
            return false;
        }
        segment.stream_index = segment.session->demuxer().firstStream(segment.media_type);
        if (segment.stream_index < 0) {
            error = "cursor input stream is unavailable: " + segment.path;
            return false;
        }
    }
    if (segment.transform_required) {
        error = "segment_execution_rejected: media transform required for " + segment.path;
        return false;
    }
    if (segment.legacy_required) {
        error = "segment_execution_rejected: legacy renderer required for " + segment.path;
        return false;
    }
    if (segment.media_type == AVMEDIA_TYPE_VIDEO &&
        !segment.session->sourceWindowStartsOnKeyframe(
            segment.stream_index, segment.source_in_us, error)) {
        return false;
    }
    if (segment.target_signature != nullptr) {
        const MediaSignature source = mediaSignatureFromStream(
            segment.session->demuxer().stream(segment.stream_index));
        std::string reason;
        if (!mediaSignaturesCompatible(source, *segment.target_signature, &reason)) {
            error = "segment_execution_rejected: " + reason + " for " + segment.path;
            return false;
        }
    }
    segment.validated = true;
    return true;
}

bool releaseSegmentUse(CursorSegment& segment, std::string& error) {
    if (segment.use_released || segment.registry == nullptr) return true;
    if (!segment.registry->releaseUse(segment.path)) {
        error = "cursor input session use was not registered for " + segment.path;
        return false;
    }
    segment.use_released = true;
    return true;
}

bool fill(PendingPacket& pending, AVPacket& scratch, const CursorSegment& segment,
          TimestampState& state, AVPacket* lastVideo, bool* haveLast,
          PacketRewriteDecision* decision, std::string& error) {
    *decision = PacketRewriteDecision::BeforeWindow;
    pending.reset();
    const AVStream* input = segment.session->demuxer().stream(segment.stream_index);
    if (input == nullptr) {
        error = "cursor input stream is unavailable: " + segment.path;
        return false;
    }
    const int64_t sourceStart = validTimestamp(input->start_time) ? input->start_time : 0;
    int64_t sortDts = AV_NOPTS_VALUE;
    const PacketRewriteDecision rewrite_decision = rewritePacket(
        scratch, input, segment.output_stream, sourceStart,
        segment.source_in_us, segment.timeline_offset_us,
        segment.duration_us, state, sortDts);
    *decision = rewrite_decision;
    if (rewrite_decision != PacketRewriteDecision::Accepted) {
        return false;
    }
    if (lastVideo != nullptr && haveLast != nullptr) {
        av_packet_unref(lastVideo);
        if (av_packet_ref(lastVideo, &scratch) < 0) {
            error = "cursor failed to retain the last video packet";
            return false;
        }
        *haveLast = true;
    }
    av_packet_move_ref(&pending.packet, &scratch);
    pending.output_stream_index = segment.output_stream->index;
    pending.sort_dts = sortDts;
    pending.ready = true;
    return true;
}

}

VideoTimelineCursor::VideoTimelineCursor(std::vector<CursorSegment> segments, TimestampState& state)
    : segments_(std::move(segments)), state_(state) {}

bool VideoTimelineCursor::emitTailPacket(std::string& error) {
    if (!tail_extension_active_ || !have_last_video_packet_) return false;
    if (tail_extension_next_us_ >= tail_extension_end_us_) {
        tail_extension_active_ = false;
        return false;
    }
    const int64_t step = last_video_packet_.duration > 0
        ? last_video_packet_.duration
        : 1;
    if (av_packet_ref(&pending_.packet, &last_video_packet_) < 0) {
        error = "cursor failed to duplicate the last video packet for tail extension";
        return false;
    }
    pending_.packet.pts = tail_extension_next_us_;
    pending_.packet.dts = tail_extension_next_us_;
    pending_.packet.duration = std::min(step, tail_extension_end_us_ - tail_extension_next_us_);
    pending_.output_stream_index = last_video_packet_.stream_index;
    pending_.sort_dts = tail_extension_next_us_;
    pending_.ready = true;
    state_.last_pts = tail_extension_next_us_;
    state_.last_dts = tail_extension_next_us_;
    tail_extension_next_us_ += step;
    return true;
}

bool VideoTimelineCursor::loadNextSegment(std::string& error) {
    if (segment_index_ >= segments_.size()) return false;
    auto& segment = segments_[segment_index_];
    if (segment.registry != nullptr && segment_index_ + 1 < segments_.size()) {
        const auto& next = segments_[segment_index_ + 1];
        segment.registry->preopenAsync(
            {next.path, next.metadata_certified});
    }
    if (!prepareSegment(segment, error)) return false;
    if (!segment.session->demuxer().seekToTimestampUs(segment.stream_index, segment.source_in_us, error)) return false;
    return true;
}

bool VideoTimelineCursor::readCurrent(std::string& error) {
    while (segment_index_ < segments_.size()) {
        auto& segment = segments_[segment_index_];
        if (tail_extension_active_) {
            if (emitTailPacket(error)) return true;
            if (!error.empty()) return false;
            if (!releaseSegmentUse(segment, error)) return false;
            ++segment_index_;
            if (segment_index_ < segments_.size() && !loadNextSegment(error)) return false;
            continue;
        }
        bool eof = false;
        bool after_window = false;
        while (!eof && !after_window) {
            if (!segment.session->demuxer().readFrame(scratch_, eof, error)) return false;
            if (eof) break;
            if (scratch_.stream_index != segment.stream_index) {
                av_packet_unref(&scratch_);
                continue;
            }
            PacketRewriteDecision decision = PacketRewriteDecision::BeforeWindow;
            if (fill(pending_, scratch_, segment, state_, &last_video_packet_, &have_last_video_packet_, &decision, error)) return true;
            av_packet_unref(&scratch_);
            if (!error.empty()) return false;
            // B-frame-safe early stop: both clocks past the window end means
            // no later packet can present inside it, so stop demuxing this
            // segment instead of scanning to EOF.
            if (decision == PacketRewriteDecision::AfterWindow) {
                after_window = true;
            }
        }
        if (segment.extend_video_tail && have_last_video_packet_ &&
            validTimestamp(state_.last_pts)) {
            const int64_t step = last_video_packet_.duration > 0
                ? last_video_packet_.duration
                : 1;
            const int64_t end = segment.timeline_offset_us + segment.duration_us;
            const int64_t next = state_.last_pts + step;
            if (next < end) {
                tail_extension_active_ = true;
                tail_extension_next_us_ = next;
                tail_extension_end_us_ = end;
                if (emitTailPacket(error)) return true;
                if (!error.empty()) return false;
            }
        }
        if (!releaseSegmentUse(segment, error)) return false;
        ++segment_index_;
        if (segment_index_ < segments_.size() && !loadNextSegment(error)) return false;
    }
    return true;
}

bool VideoTimelineCursor::prime(std::string& error) {
    if (primed_) return pending_.ready;
    primed_ = true;
    if (!loadNextSegment(error)) return segments_.empty();
    return readCurrent(error);
}

bool VideoTimelineCursor::advance(std::string& error) {
    pending_.reset();
    return readCurrent(error);
}

AudioTimelineCursor::AudioTimelineCursor(std::vector<CursorSegment> segments, TimestampState& state)
    : segments_(std::move(segments)), state_(state) {}

bool AudioTimelineCursor::loadNextSegment(std::string& error) {
    if (segment_index_ >= segments_.size()) return false;
    auto& segment = segments_[segment_index_];
    if (segment.registry != nullptr && segment_index_ + 1 < segments_.size()) {
        const auto& next = segments_[segment_index_ + 1];
        segment.registry->preopenAsync(
            {next.path, next.metadata_certified});
    }
    if (!prepareSegment(segment, error)) return false;
    return segment.session->demuxer().seekToTimestampUs(segment.stream_index, segment.source_in_us, error);
}

bool AudioTimelineCursor::readCurrent(std::string& error) {
    while (segment_index_ < segments_.size()) {
        auto& segment = segments_[segment_index_];
        bool eof = false;
        bool after_window = false;
        while (!eof && !after_window) {
            if (!segment.session->demuxer().readFrame(scratch_, eof, error)) return false;
            if (eof) break;
            if (scratch_.stream_index != segment.stream_index) {
                av_packet_unref(&scratch_);
                continue;
            }
            PacketRewriteDecision decision = PacketRewriteDecision::BeforeWindow;
            if (fill(pending_, scratch_, segment, state_, nullptr, nullptr, &decision, error)) return true;
            av_packet_unref(&scratch_);
            if (!error.empty()) return false;
            // Audio has no decode/presentation reorder (pts == dts), so the
            // first packet past the window on both clocks ends the segment.
            if (decision == PacketRewriteDecision::AfterWindow) {
                after_window = true;
            }
        }
        if (!releaseSegmentUse(segment, error)) return false;
        ++segment_index_;
        if (segment_index_ < segments_.size() && !loadNextSegment(error)) return false;
    }
    return true;
}

bool AudioTimelineCursor::prime(std::string& error) {
    if (primed_) return pending_.ready;
    primed_ = true;
    if (!loadNextSegment(error)) return segments_.empty();
    return readCurrent(error);
}

bool AudioTimelineCursor::advance(std::string& error) {
    pending_.reset();
    return readCurrent(error);
}

} // namespace velox::media::packet

#endif
