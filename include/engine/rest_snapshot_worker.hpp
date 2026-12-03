#pragma once

#include "engine/bootstrap.hpp"
#include "networking/rest_client.hpp"

#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>

// SnapshotProvider backed by Binance REST: one background thread serves the
// bootstrap requests of every symbol.
//
//   shard  --submit()-->  worker thread --asyncRequest-->  IO thread (HTTP)
//   IO callback --> completed queue --> worker thread parses JSON
//   worker thread --deliverBootstrapResult()--> engine inbox (SPSC)
//
// Requests run concurrently on the IO thread, so a slow snapshot for one
// symbol never delays another. Parsing happens here, off both the shard and
// the IO thread. The worker is the single producer of every engine's inbox.
class RestSnapshotWorker final : public SnapshotProvider
{
public:
    explicit RestSnapshotWorker(net::io_context& ioc, const std::string& host = "api.binance.com");
    ~RestSnapshotWorker() override;

    RestSnapshotWorker(const RestSnapshotWorker&) = delete;
    RestSnapshotWorker& operator=(const RestSnapshotWorker&) = delete;

    void start();
    // Stop processing. In-flight HTTP requests may still complete on the IO
    // thread afterwards; their callbacks only touch this object, so destroy
    // it after the IO thread has been joined.
    void stop();
    void join();

    void submit(std::unique_ptr<BootstrapResult> request) override;

private:
    struct Completed {
        std::unique_ptr<BootstrapResult> request;
        RestResponse response;
    };

    void run();
    void issue(std::unique_ptr<BootstrapResult> request);
    void finish(Completed& done);

    RestClient rest_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::unique_ptr<BootstrapResult>> pending_;  // guarded by mutex_
    std::deque<Completed> completed_;                       // guarded by mutex_
    bool stopping_ = false;                                 // guarded by mutex_
    std::thread thread_;
};
