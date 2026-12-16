#pragma once

#include "storage.hpp"
#include <algorithm>
#include <charconv>
#include <condition_variable>
#include <cstdlib>
#include <csignal>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <sys/file.h>
#include <thread>

namespace lsm {
class Table {
public:
    struct Index {
        std::string key;
        std::uint64_t sequence;
        off_t offset;
        bool deleted;
    };
    using Iterator = std::vector<Index>::const_iterator;

private:
    File file_;
    std::vector<Index> index_;
    Bloom filter_{0};
public:
    const fs::path path;
    std::uint64_t maxSequence = 0;

    explicit Table(const fs::path& name) : file_(name, O_RDONLY), path(name) {
        off_t position = 0;
        while (true) {
            const auto start = position;
            Record record;
            const auto status = readRecord(file_, position, record);
            if (status == ReadStatus::eof) break;
            if (status != ReadStatus::complete || (!index_.empty() && index_.back().key >= record.key)) {
                throw std::runtime_error("Invalid SSTable: " + name.string());
            }
            maxSequence = std::max(maxSequence, record.sequence);
            index_.push_back({std::move(record.key), record.sequence, start, !record.value});
        }
        if (index_.empty()) throw std::runtime_error("Empty SSTable: " + name.string());
        filter_ = Bloom(index_.size());
        for (const auto& entry : index_) filter_.add(entry.key);
    }

    Iterator lowerBound(const std::string& key) const {
        return std::lower_bound(index_.begin(), index_.end(), key,
                                [](const Index& item, const std::string& value) { return item.key < value; });
    }
    Iterator end() const { return index_.end(); }
    const Index* find(const std::string& key) const {
        if (!filter_.mayContain(key)) return nullptr;
        const auto result = lowerBound(key);
        return result != end() && result->key == key ? &*result : nullptr;
    }
    Record read(const Index& entry) const {
        Record record;
        auto offset = entry.offset;
        if (readRecord(file_, offset, record) != ReadStatus::complete ||
            record.sequence != entry.sequence || record.key != entry.key) {
            throw std::runtime_error("SSTable index no longer matches file");
        }
        return record;
    }
};

class Store {
    using Tables = std::vector<std::shared_ptr<Table>>;
    using Memtable = std::map<std::string, Record>;
    struct Candidate {
        const Table* table = nullptr;
        const Table::Index* index = nullptr;
        const Record* memory = nullptr;
        std::uint64_t sequence() const { return memory ? memory->sequence : index ? index->sequence : 0; }
        bool deleted() const { return memory ? !memory->value : index->deleted; }
        Record read() const { return memory ? *memory : table->read(*index); }
    };
    using Candidates = std::map<std::string, Candidate>;
    fs::path directory_;
    File directoryFile_;
    File lock_;
    std::unique_ptr<File> wal_;
    std::size_t flushLimit_;
    std::size_t memoryBytes_ = 0;
    std::size_t walBytes_ = 0;
    std::uint64_t sequence_ = 0;
    std::uint64_t generation_ = 0;
    Memtable memory_;
    Tables tables_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool stopping_ = false;
    std::string failure_;
    std::thread worker_;

    static fs::path prepareDirectory(const fs::path& directory) {
        fs::create_directories(directory);
        return directory;
    }

    static std::size_t recordBytes(const Record& record) {
        return record.key.size() + (record.value ? record.value->size() : 0) + 64;
    }
    void remember(Record record) {
        auto old = memory_.find(record.key);
        if (old != memory_.end()) memoryBytes_ -= recordBytes(old->second);
        memoryBytes_ += recordBytes(record);
        auto key = record.key;
        memory_.insert_or_assign(std::move(key), std::move(record));
    }
    fs::path nextTable() {
        if (generation_ == std::numeric_limits<std::uint64_t>::max()) throw std::runtime_error("Table generation exhausted");
        return directory_ / ("sst-" + std::to_string(++generation_));
    }
    void recover() {
        for (const auto& entry : fs::directory_iterator(directory_)) {
            const auto name = entry.path().filename().string();
            if (name.rfind("sst-", 0) != 0 || name.size() == 4) continue;
            if (entry.path().extension() == ".tmp") continue;
            std::uint64_t generation;
            const auto parsed = std::from_chars(name.data() + 4, name.data() + name.size(), generation);
            if (parsed.ec != std::errc{} || parsed.ptr != name.data() + name.size()) {
                throw std::runtime_error("Invalid SSTable filename: " + name);
            }
            generation_ = std::max(generation_, generation);
            auto table = std::make_shared<Table>(entry.path());
            sequence_ = std::max(sequence_, table->maxSequence);
            tables_.push_back(std::move(table));
        }
        const auto checkpoint = sequence_;
        off_t offset = 0;
        std::uint64_t previous = 0;
        while (true) {
            Record record;
            const auto status = readRecord(*wal_, offset, record);
            if (status == ReadStatus::eof) break;
            if (status == ReadStatus::partial) {
                wal_->truncate(offset);
                wal_->sync();
                break;
            }
            if (record.sequence <= previous) throw std::runtime_error("WAL sequence went backwards");
            previous = record.sequence;
            if (record.sequence > checkpoint) {
                sequence_ = record.sequence;
                remember(std::move(record));
            }
        }
        walBytes_ = static_cast<std::size_t>(offset);
    }

    template<class Write>
    std::shared_ptr<Table> publish(const fs::path& path, Write write) {
        auto temporary = path;
        temporary += ".tmp";
        File output(temporary, O_WRONLY | O_CREAT | O_TRUNC);
        write(output);
        output.sync();
        fs::rename(temporary, path);
        directoryFile_.sync();
        return std::make_shared<Table>(path);
    }

    void flush() {
        auto table = publish(nextTable(), [&](const File& output) {
            for (const auto& pair : memory_) output.write(encode(pair.second));
        });
        // If a crash happens before truncation, replay skips sequences
        // already covered by the durable table.
        tables_.push_back(std::move(table));
#ifdef LSM_TEST_CRASH
        if (std::getenv("LSM_STOP_AFTER_PUBLISH")) ::raise(SIGSTOP);
#endif
        wal_->truncate(0);
        wal_->sync();
        memory_.clear();
        memoryBytes_ = 0;
        walBytes_ = 0;
        changed_.notify_one();
    }

    static void collect(Candidates& entries, const Table& table, const std::string& start,
                        const std::optional<std::string>& end) {
        for (auto it = table.lowerBound(start); it != table.end() && (!end || it->key < *end); ++it) {
            auto& winner = entries[it->key];
            if (it->sequence > winner.sequence()) winner = {&table, &*it, nullptr};
        }
    }

    void compact() {
        std::unique_lock<std::mutex> lock(mutex_);
        while (true) {
            changed_.wait(lock, [&] { return stopping_ || !failure_.empty() || tables_.size() >= 4; });
            if (stopping_ || !failure_.empty()) return;
            try {
                const auto inputs = tables_;
                const auto path = nextTable();
                lock.unlock();
                Candidates winners;
                for (const auto& table : inputs) collect(winners, *table, "", std::nullopt);
                auto merged = publish(path, [&](const File& output) {
                    // Keep tombstones because a crash can leave some old inputs on disk.
                    for (const auto& pair : winners) output.write(encode(pair.second.read()));
                });
                lock.lock();
                tables_.push_back(std::move(merged));
                for (const auto& input : inputs) {
                    tables_.erase(std::find(tables_.begin(), tables_.end(), input));
                }
                lock.unlock();
                for (const auto& table : inputs) fs::remove(table->path);
                directoryFile_.sync();
                lock.lock();
            } catch (const std::exception& error) {
                if (!lock.owns_lock()) lock.lock();
                failure_ = error.what();
                return;
            }
        }
    }

public:
    explicit Store(const fs::path& directory, std::size_t flushLimit = 256 * 1024)
        : directory_(prepareDirectory(directory)), directoryFile_(directory_, O_RDONLY | O_DIRECTORY),
          lock_(directory_ / "LOCK", O_RDWR | O_CREAT), flushLimit_(flushLimit) {
        if (!flushLimit_) throw std::invalid_argument("Flush size must be positive");
        if (::flock(lock_.fd(), LOCK_EX | LOCK_NB) < 0) throw systemError("lock database (is it already open?)");
        wal_ = std::make_unique<File>(directory_ / "wal", O_RDWR | O_CREAT | O_APPEND);
        directoryFile_.sync();
        recover();
        if (!memory_.empty() && (memoryBytes_ >= flushLimit_ || walBytes_ >= flushLimit_)) flush();
        worker_ = std::thread([this] { compact(); });
    }
    ~Store() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        changed_.notify_one();
        worker_.join();
    }

    static void validateKey(const std::string& key) {
        if (key.empty() || key.size() > maxKey) throw std::invalid_argument("Key must contain 1 to 1024 bytes");
    }
    void write(std::string key, std::optional<std::string> value) {
        validateKey(key);
        if (value && value->size() > maxValue) throw std::invalid_argument("Value exceeds 1 MiB");
        std::lock_guard<std::mutex> lock(mutex_);
        if (!failure_.empty()) throw std::runtime_error("Writes disabled: " + failure_);
        if (sequence_ == std::numeric_limits<std::uint64_t>::max()) throw std::runtime_error("Sequence exhausted");
        try {
            Record record{++sequence_, std::move(key), std::move(value)};
            const auto bytes = encode(record);
#ifdef LSM_TEST_CRASH
            if (const auto* keyToStop = std::getenv("LSM_STOP_ON_KEY"); keyToStop && record.key == keyToStop) {
                wal_->write(std::string_view(bytes).substr(0, bytes.size() / 2));
                wal_->sync();
                ::raise(SIGSTOP);
                wal_->write(std::string_view(bytes).substr(bytes.size() / 2));
            } else
#endif
            wal_->write(bytes);
            wal_->sync();
            walBytes_ += bytes.size();
            remember(std::move(record));
            if (memoryBytes_ >= flushLimit_ || walBytes_ >= flushLimit_) flush();
        } catch (const std::exception& error) {
            failure_ = error.what();
            throw;
        }
    }

    std::optional<std::string> get(const std::string& key) {
        validateKey(key);
        std::lock_guard<std::mutex> lock(mutex_);
        if (const auto it = memory_.find(key); it != memory_.end()) return it->second.value;
        Candidate winner;
        for (const auto& table : tables_) {
            const auto* match = table->find(key);
            if (match && match->sequence > winner.sequence()) winner = {table.get(), match, nullptr};
        }
        return winner.sequence() && !winner.deleted() ? winner.read().value : std::nullopt;
    }

    std::vector<Record> scan(const std::string& start, const std::optional<std::string>& end, std::size_t limit, bool exclusive = false) {
        if (start.size() > maxKey || (end && end->size() > maxKey) || (end && start > *end) || !limit || limit > 1000) {
            throw std::invalid_argument("Invalid scan bounds or limit (1 to 1000)");
        }
        std::lock_guard<std::mutex> lock(mutex_);
        Candidates winners;
        for (const auto& table : tables_) collect(winners, *table, start, end);
        for (auto it = memory_.lower_bound(start); it != memory_.end() && (!end || it->first < *end); ++it) {
            winners[it->first] = {nullptr, nullptr, &it->second};
        }
        std::vector<Record> result;
        std::size_t bytes = 0;
        for (const auto& pair : winners) {
            if ((exclusive && pair.first == start) || pair.second.deleted()) continue;
            auto record = pair.second.read();
            bytes += record.key.size() + record.value->size();
            // Keep one response bounded even when every value is near 1 MiB.
            if (bytes > 8 * maxValue && !result.empty()) break;
            result.push_back(std::move(record));
            if (result.size() == limit) break;
        }
        return result;
    }
};
}
