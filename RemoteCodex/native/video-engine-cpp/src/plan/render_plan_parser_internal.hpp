#pragma once

#include "velox/plan/render_plan.hpp"

#include <optional>
#include <string>
#include <unordered_map>

namespace velox::plan {
void recordV1RejectedEntry();
}

namespace velox::plan::detail {

std::string extractObjectBlock(const std::string& json, const std::string& key);
using BindingPaths = std::unordered_map<std::string, std::string>;
BindingPaths parseBindingPaths(const std::string& bindingsBlock);
const std::string* bindingPathFor(const BindingPaths& bindings, const std::string& assetId);

std::optional<RenderPlan> parseRenderPlanV1(
    const std::string& jsonStr,
    RenderPlan plan);

std::optional<RenderPlan> parseRenderPlanV2(
    const std::string& jsonStr,
    RenderPlan plan);

} // namespace velox::plan::detail
