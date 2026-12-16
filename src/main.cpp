#include "lsm.hpp"
#include "httplib.h"
#include <iostream>

namespace {
std::size_t number(std::string_view text) {
    std::size_t value = 0;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) {
        throw std::invalid_argument("Expected a positive integer");
    }
    return value;
}

std::string hex(std::string_view value) {
    static constexpr auto digits = "0123456789abcdef";
    std::string output;
    output.reserve(value.size() * 2);
    for (unsigned char byte : value) {
        output += digits[byte >> 4];
        output += digits[byte & 15];
    }
    return output;
}

std::string scanJson(const std::vector<lsm::Record>& records) {
    std::string json = "{\"items\":[";
    bool first = true;
    for (const auto& entry : records) {
        if (!first) json += ',';
        first = false;
        json += "{\"key_hex\":\"" + hex(entry.key) + "\",\"value_hex\":\"" + hex(*entry.value) + "\"}";
    }
    json += "],\"last_key_hex\":";
    return json + (records.empty() ? "null" : "\"" + hex(records.back().key) + "\"") + "}\n";
}

template<class Handler>
auto guarded(Handler handler) {
    return [handler](const httplib::Request& request, httplib::Response& response) {
        response.set_header("Cache-Control", "no-store");
        try {
            handler(request, response);
        } catch (const std::invalid_argument& error) {
            response.status = 400;
            response.set_content(error.what(), "text/plain");
        } catch (const std::exception& error) {
            std::cerr << error.what() << '\n';
            response.status = 503;
            response.set_content("Storage unavailable", "text/plain");
        }
    };
}

int serve(lsm::Store& store, std::size_t port) {
    if (!port || port > 65535) throw std::invalid_argument("Port must be between 1 and 65535");
    httplib::Server server;
    server.new_task_queue = [] { return new httplib::ThreadPool(4); };
    server.set_payload_max_length(lsm::maxValue);
    server.set_read_timeout(5);
    server.set_write_timeout(5);
    server.Get("/healthz", [](const auto&, auto& response) { response.set_content("ok\n", "text/plain"); });
    server.Get("/kv", guarded([&](const auto& request, auto& response) {
        const auto value = store.get(request.get_param_value("key"));
        if (!value) response.status = 404;
        else response.set_content(*value, "application/octet-stream");
    }));
    server.Put("/kv", guarded([&](const auto& request, auto& response) {
        store.write(request.get_param_value("key"), request.body);
        response.status = 204;
    }));
    server.Delete("/kv", guarded([&](const auto& request, auto& response) {
        store.write(request.get_param_value("key"), std::nullopt);
        response.status = 204;
    }));
    server.Get("/scan", guarded([&](const auto& request, auto& response) {
        const bool exclusive = request.has_param("after");
        if (exclusive && request.has_param("start")) throw std::invalid_argument("Choose start or after");
        const auto start = request.get_param_value(exclusive ? "after" : "start");
        const auto end = request.has_param("end")
            ? std::optional<std::string>(request.get_param_value("end")) : std::nullopt;
        const auto limit = request.has_param("limit") ? number(request.get_param_value("limit")) : 100;
        response.set_content(scanJson(store.scan(start, end, limit, exclusive)), "application/json");
    }));
    std::cout << "Serving on http://127.0.0.1:" << port << std::endl;
    if (!server.listen("127.0.0.1", static_cast<int>(port))) throw std::runtime_error("Could not listen");
    return 0;
}
}

int main(int argc, char** argv) {
    try {
        if (argc < 3) throw std::invalid_argument("Usage: kv DIRECTORY get|put|delete|scan|serve [arguments]");
        const std::string operation = argv[2];
        if (operation == "serve" && argc <= 5) {
            lsm::Store store(argv[1], argc == 5 ? number(argv[4]) : 256 * 1024);
            return serve(store, argc >= 4 ? number(argv[3]) : 3500);
        }
        if (operation == "get" && argc == 4) {
            lsm::Store store(argv[1]);
            const auto value = store.get(argv[3]);
            if (!value) return 1;
            std::cout << *value;
        } else if (operation == "put" && argc == 5) {
            lsm::Store store(argv[1]);
            store.write(argv[3], std::string(argv[4]));
        } else if (operation == "delete" && argc == 4) {
            lsm::Store store(argv[1]);
            store.write(argv[3], std::nullopt);
        } else if (operation == "scan" && argc <= 6) {
            lsm::Store store(argv[1]);
            const auto end = argc >= 5 ? std::optional<std::string>(argv[4]) : std::nullopt;
            std::cout << scanJson(store.scan(argc >= 4 ? argv[3] : "", end, argc == 6 ? number(argv[5]) : 100));
        } else {
            throw std::invalid_argument("Invalid command or argument count");
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 2;
    }
}
