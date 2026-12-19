#pragma once
#include "supermaster/master_registry.hpp"
#include <optional>
#include <vector>
class MasterSelector {
public:
    explicit MasterSelector(MasterRegistry& registry) : registry_(registry) {}
    std::optional<MasterRecord> select(const gpu::lb::v1::Subtask& task) const;
    static std::optional<MasterRecord> selectFrom(const std::vector<MasterRecord>&,
                                                   const gpu::lb::v1::Subtask&);
private:
    MasterRegistry& registry_;
};
