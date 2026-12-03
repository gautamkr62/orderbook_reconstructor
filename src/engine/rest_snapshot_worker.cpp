#include "engine/rest_snapshot_worker.hpp"

#include "engine/snapshot_parser.hpp"
#include "engine/symbol_engine.hpp"

#include <algorithm>
#include <cctype>
#include <iostream>

RestSnapshotWorker::RestSnapshotWorker(net::io_context& ioc, const std::string& host)
    : rest_(ioc, host)
{
}

RestSnapshotWorker::~RestSnapshotWorker()
{
    stop();
    join();
}

void RestSnapshotWorker::start()
{
    thread_ = std::thread([this] { run(); });
}

void RestSnapshotWorker::stop()
{
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
}

void RestSnapshotWorker::join()
{
    if (thread_.joinable())
        thread_.join();
}

void RestSnapshotWorker::submit(std::unique_ptr<BootstrapResult> request)
{
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_.push_back(std::move(request));
    }
    cv_.notify_one();
}

void RestSnapshotWorker::run()
{
    std::deque<std::unique_ptr<BootstrapResult>> pending;
    std::deque<Completed> completed;
    for (;;) {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] { return stopping_ || !pending_.empty() || !completed_.empty(); });
            if (stopping_)
                return;
            pending.swap(pending_);
            completed.swap(completed_);
        }
        for (auto& request : pending)
            issue(std::move(request));
        pending.clear();
        for (auto& done : completed)
            finish(done);
        completed.clear();
    }
}

void RestSnapshotWorker::issue(std::unique_ptr<BootstrapResult> request)
{
    const std::string& symbol = request->info.symbol;
    if (symbol.empty() || !std::all_of(symbol.begin(), symbol.end(),
                                       [](unsigned char c) { return std::isalnum(c); })) {
        request->error = "invalid symbol '" + symbol + "'";
        Completed done{std::move(request), RestResponse{}};
        finish(done);
        return;
    }

    const std::string target = request->kind == BootstrapKind::SymbolInfo
        ? "/api/v3/exchangeInfo?symbol=" + symbol
        : "/api/v3/depth?symbol=" + symbol + "&limit=" + std::to_string(request->depth);

    // std::function needs a copyable callable: carry the request in a shared_ptr.
    auto holder = std::make_shared<std::unique_ptr<BootstrapResult>>(std::move(request));
    rest_.asyncRequest(target, [this, holder](RestResponse response) {
        // IO thread (or this thread on synchronous setup failure): just hand off.
        {
            std::lock_guard<std::mutex> lock(mutex_);
            completed_.push_back(Completed{std::move(*holder), std::move(response)});
        }
        cv_.notify_one();
    });
}

void RestSnapshotWorker::finish(Completed& done)
{
    BootstrapResult& r = *done.request;
    if (r.error.empty()) {
        if (!done.response.ok()) {
            r.error = "HTTP " + std::to_string(done.response.status) + ": " + done.response.body.substr(0, 200);
        } else if (r.kind == BootstrapKind::SymbolInfo) {
            r.ok = parseExchangeInfo(done.response.body, r.info, r.error);
        } else {
            r.ok = parseDepthSnapshot(done.response.body, r.info.tick_decimals, r.info.qty_decimals,
                                      r.last_update_id, r.bids, r.asks, r.error);
        }
    }
    SymbolEngine* engine = r.engine;
    engine->deliverBootstrapResult(std::move(done.request));
}
