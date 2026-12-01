#include "velox/core/canonical_video_profile.hpp"
#include "velox/core/canonical_video_profile_data_generated.hpp"

namespace velox::core {

media::MediaSignature mediaSignatureFromCanonicalProfile(
    const CanonicalVideoProfile& profile) {
    media::MediaSignature signature;
    signature.kind = media::MediaKind::Video;
    signature.codec_id = profile.codec_id;
    signature.profile = profile.profile;
    signature.level = profile.level;
    signature.width = profile.width;
    signature.height = profile.height;
    signature.pixel_format = profile.pixel_format;
    signature.frame_rate_num = profile.fps_num;
    signature.frame_rate_den = profile.fps_den;
    // extradata stays empty by design (see header): the canonical identity
    // does not pin bitstream-level extradata.
    return signature;
}

const CanonicalVideoProfile& canonicalVideoProfileV1() {
    constexpr const auto& data = profile_catalog::kProgressiveV1;
    static const CanonicalVideoProfile profile{
        .profile_id = std::string(data.profile_id),
        .stream_profile_id = std::string(data.stream_profile_id),
        .layout = data.container_layout == "fragmented"
            ? Mp4Layout::Fragmented : Mp4Layout::Progressive,
        .container = std::string(data.container),
        .stream_codec = std::string(data.codec),
        .pixel_format_name = std::string(data.pixel_format),
        .codec_profile_name = std::string(data.codec_profile),
        .codec_level_name = std::string(data.codec_level),
        .time_base_num = data.time_base_num,
        .time_base_den = data.time_base_den,
        .codec = "libx264",
        .codec_id = 27,
        .width = data.width,
        .height = data.height,
        .fps_num = data.fps_num,
        .fps_den = data.fps_den,
        .pixel_format = 0,
        .profile = 100,
        .level = 40,
        .gop_size = data.gop_size,
        .max_b_frames = data.b_frames,
        .preset = "medium",
        .crf = 23,
        .version = data.version,
    };
    return profile;
}

const CanonicalVideoProfile& canonicalVideoProfileFmp4StreamV1() {
    constexpr const auto& data = profile_catalog::kFmp4StreamV1;
    static const CanonicalVideoProfile profile{
        .profile_id = std::string(data.profile_id),
        .stream_profile_id = std::string(data.stream_profile_id),
        .layout = data.container_layout == "fragmented"
            ? Mp4Layout::Fragmented : Mp4Layout::Progressive,
        .container = std::string(data.container),
        .stream_codec = std::string(data.codec),
        .pixel_format_name = std::string(data.pixel_format),
        .codec_profile_name = std::string(data.codec_profile),
        .codec_level_name = std::string(data.codec_level),
        .time_base_num = data.time_base_num,
        .time_base_den = data.time_base_den,
        .codec = "libx264",
        .codec_id = 27,
        .width = data.width,
        .height = data.height,
        .fps_num = data.fps_num,
        .fps_den = data.fps_den,
        .pixel_format = 0,
        .profile = 100,
        .level = 40,
        .gop_size = data.gop_size,
        .max_b_frames = data.b_frames,
        .preset = "medium",
        .crf = 23,
        .version = data.version,
    };
    return profile;
}

std::optional<CanonicalVideoProfile> resolveCanonicalVideoProfile(
    const std::string& profile_id, std::string& error) {
    if (profile_id == canonicalVideoProfileV1().profile_id) {
        return canonicalVideoProfileV1();
    }
    if (profile_id == canonicalVideoProfileFmp4StreamV1().profile_id) {
        return canonicalVideoProfileFmp4StreamV1();
    }
    error = "canonical video profile \"" + profile_id + "\" is not registered";
    return std::nullopt;
}

} // namespace velox::core
