#pragma once

#include <array>
#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

namespace lsm {
namespace fs = std::filesystem;
constexpr std::size_t maxKey = 1024;
constexpr std::size_t maxValue = 1024 * 1024;

inline std::system_error systemError(const char* operation) {
    return {errno, std::generic_category(), operation};
}

class File {
    int fd_ = -1;
public:
    File(const fs::path& path, int flags) {
        fd_ = ::open(path.c_str(), flags | O_CLOEXEC, 0600);
        if (fd_ < 0) throw systemError("open");
    }
    ~File() { ::close(fd_); }
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    int fd() const { return fd_; }
    void sync() const { if (::fsync(fd_) < 0) throw systemError("fsync"); }
    void truncate(off_t size) const {
        if (::ftruncate(fd_, size) < 0) throw systemError("truncate");
    }
    void write(std::string_view data) const {
        while (!data.empty()) {
            auto length = ::write(fd_, data.data(), data.size());
            if (length < 0 && errno == EINTR) continue;
            if (length <= 0) throw systemError("write");
            data.remove_prefix(static_cast<std::size_t>(length));
        }
    }
    std::size_t read(char* dest, std::size_t size, off_t offset) const {
        std::size_t readBytes = 0;
        while (readBytes < size) {
            const auto length = ::pread(fd_, dest + readBytes, size - readBytes, offset + readBytes);
            if (length < 0 && errno == EINTR) continue;
            if (length < 0) throw systemError("pread");
            if (length == 0) break;
            readBytes += static_cast<std::size_t>(length);
        }
        return readBytes;
    }
};

struct Record {
    std::uint64_t sequence;
    std::string key;
    std::optional<std::string> value;
};

inline std::uint64_t hashBytes(std::string_view bytes, std::uint64_t seed = 14695981039346656037ULL) {
    for (unsigned char byte : bytes) {
        seed ^= byte;
        seed *= 1099511628211ULL;
    }
    return seed;
}

inline void appendInteger(std::string& out, std::uint64_t value, unsigned bytes) {
    for (unsigned i = 0; i < bytes; ++i) out += static_cast<char>(value >> (8 * i));
}

inline std::uint64_t integer(std::string_view bytes) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        value |= static_cast<std::uint64_t>(static_cast<unsigned char>(bytes[i])) << (8 * i);
    }
    return value;
}

inline std::string encode(const Record& record) {
    std::string payload;
    payload.reserve(13 + record.key.size() + (record.value ? record.value->size() : 0));
    appendInteger(payload, record.sequence, 8);
    appendInteger(payload, record.key.size(), 4);
    payload += record.value ? '\1' : '\0';
    payload += record.key;
    if (record.value) payload += *record.value;
    std::string frame;
    appendInteger(frame, payload.size(), 4);
    appendInteger(frame, hashBytes(payload), 8);
    frame += payload;
    return frame;
}

enum class ReadStatus { complete, eof, partial };

inline ReadStatus readRecord(const File& file, off_t& offset, Record& record) {
    char header[12];
    auto length = file.read(header, sizeof header, offset);
    if (!length) return ReadStatus::eof;
    if (length < sizeof header) return ReadStatus::partial;
    const auto size = integer(std::string_view(header, 4));
    if (size < 14 || size > 13 + maxKey + maxValue) throw std::runtime_error("Invalid record size");
    std::string payload(size, '\0');
    if (file.read(payload.data(), payload.size(), offset + sizeof header) < payload.size()) {
        return ReadStatus::partial;
    }
    if (integer(std::string_view(header + 4, 8)) != hashBytes(payload)) {
        throw std::runtime_error("Record checksum mismatch");
    }
    const auto keySize = integer(std::string_view(payload).substr(8, 4));
    const auto type = payload[12];
    const auto sequence = integer(std::string_view(payload).substr(0, 8));
    if (!sequence || !keySize || keySize > maxKey || keySize > size - 13 ||
        (type != '\0' && type != '\1') || (type == '\0' && keySize != size - 13) ||
        size - 13 - keySize > maxValue) {
        throw std::runtime_error("Invalid record contents");
    }
    record = {sequence, payload.substr(13, keySize), std::nullopt};
    if (type == '\1') record.value = payload.substr(13 + keySize);
    offset += sizeof header + payload.size();
    return ReadStatus::complete;
}

class Bloom {
    static constexpr unsigned probes = 7;
    std::vector<std::uint64_t> words_;
    std::array<std::uint64_t, 2> hashes(std::string_view key) const {
        return {hashBytes(key), hashBytes(key, 0x9e3779b97f4a7c15ULL) | 1ULL};
    }
public:
    explicit Bloom(std::size_t keys) : words_((keys * 12 + 63) / 64 + 1) {}
    void add(std::string_view key) {
        const auto hash = hashes(key);
        for (unsigned i = 0; i < probes; ++i) {
            auto bit = (hash[0] + i * hash[1]) % (words_.size() * 64);
            words_[bit / 64] |= 1ULL << (bit % 64);
        }
    }
    bool mayContain(std::string_view key) const {
        const auto hash = hashes(key);
        for (unsigned i = 0; i < probes; ++i) {
            auto bit = (hash[0] + i * hash[1]) % (words_.size() * 64);
            if (!(words_[bit / 64] & (1ULL << (bit % 64)))) return false;
        }
        return true;
    }
};
}
