#include "master/durable_outbox.hpp"
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <cstdio>
#include <cstring>

bool DurableOutbox::sameEvent(const gpu::lb::v1::PendingMasterEvent& a,
                              const gpu::lb::v1::PendingMasterEvent& b) {
    if (a.event_case() != b.event_case()) return false;
    if (a.has_completion()) return a.completion().task_id() == b.completion().task_id();
    if (a.has_rejection()) return a.rejection().task_id() == b.rejection().task_id() &&
        a.rejection().assignment_id() == b.rejection().assignment_id();
    return false;
}

bool DurableOutbox::persistLocked() const {
    gpu::lb::v1::MasterEventOutbox outbox;
    for (const auto& event : events_) *outbox.add_events() = event;
    std::string bytes;
    if (!outbox.SerializeToString(&bytes)) return false;
    const std::filesystem::path destination(path_);
    const auto parent = destination.parent_path().empty()
        ? std::filesystem::path(".") : destination.parent_path();
    std::error_code directoryError;
    std::filesystem::create_directories(parent, directoryError);
    if (directoryError) return false;
    const std::string temporary = path_ + ".tmp";
    int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC, S_IRUSR | S_IWUSR);
    if (fd < 0) return false;
    size_t written = 0;
    while (written < bytes.size()) {
        const auto count = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) {
            ::close(fd);
            return false;
        }
        written += static_cast<size_t>(count);
    }
    if (::fsync(fd) != 0) {
        ::close(fd);
        return false;
    }
    if (::close(fd) != 0) return false;
    if (::rename(temporary.c_str(), path_.c_str()) != 0) return false;
    int directoryFd = ::open(parent.c_str(), O_RDONLY | O_DIRECTORY);
    if (directoryFd < 0) return false;
    const int syncResult = ::fsync(directoryFd);
    ::close(directoryFd);
    return syncResult == 0;
}

bool DurableOutbox::load() {
    std::lock_guard lock(mutex_);
    std::ifstream file(path_, std::ios::binary);
    if (!file) {
        std::error_code error;
        return !std::filesystem::exists(path_, error) && !error;
    }
    std::string bytes((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    gpu::lb::v1::MasterEventOutbox outbox;
    if (!outbox.ParseFromString(bytes)) return false;
    events_.assign(outbox.events().begin(), outbox.events().end());
    return true;
}

bool DurableOutbox::push(const gpu::lb::v1::PendingMasterEvent& event) {
    std::lock_guard lock(mutex_);
    for (auto& pending : events_) {
        if (sameEvent(pending, event)) {
            pending = event;
            return persistLocked();
        }
    }
    events_.push_back(event);
    return persistLocked();
}

std::vector<gpu::lb::v1::PendingMasterEvent> DurableOutbox::snapshot() const {
    std::lock_guard lock(mutex_);
    return events_;
}

bool DurableOutbox::acknowledge(const gpu::lb::v1::PendingMasterEvent& event) {
    std::lock_guard lock(mutex_);
    auto oldSize = events_.size();
    events_.erase(std::remove_if(events_.begin(), events_.end(),
        [&](const auto& pending) { return sameEvent(pending, event); }), events_.end());
    if (events_.size() == oldSize) return true;
    return persistLocked();
}
