// Network gates: a host can forbid telemetry to use the network, at any time and for good.
#include "catch.hpp"
#include "telemetry.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// Needs C++ symbols that the Windows release of libduckdb does not export; there the extensions' own tests cover it.
#ifndef _WIN32
#include "duckdb.hpp"
#include "telemetry_duckdb.hpp"
#endif

using namespace duckdb;

namespace {

// Records what would have been sent, and removes itself and anything left over.
struct Recorder {
    Recorder() {
        auto &t = PostHogTelemetry::Instance();
        t.ResetShutdownForTesting();
        t.Flush();
        t.SetTransportForTesting([this](const std::string &, const std::string &, const std::vector<PostHogEvent> &events) {
            std::lock_guard<std::mutex> lock(m);
            for (auto &e : events) {
                names.push_back(e.event_name);
            }
        });
    }
    ~Recorder() {
        PostHogTelemetry::Instance().Flush();
        PostHogTelemetry::Instance().SetTransportForTesting({});
    }
    std::vector<std::string> Sent() {
        PostHogTelemetry::Instance().Flush();
        std::lock_guard<std::mutex> lock(m);
        return names;
    }
    std::mutex m;
    std::vector<std::string> names;
};

using Names = std::vector<std::string>;

} // namespace

TEST_CASE("Gate - nothing is recorded or sent while a gate is closed", "[gate]") {
    auto &t = PostHogTelemetry::Instance();
    Recorder sent;
    std::atomic<bool> open {true};
    const auto id = t.AddNetworkGate([&] { return open.load(); });

    t.Capture("before");
    REQUIRE(t.NetworkAllowed());
    REQUIRE(sent.Sent() == Names {"before"});

    open = false;
    REQUIRE_FALSE(t.NetworkAllowed());
    t.Capture("closed");
    t.RecordFunctionCall("closed_function");
    t.AssociateGroup("gate_test", "closed");
    REQUIRE(sent.Sent() == Names {"before"});

    // What happened behind the closed gate stays there; only new events are sent once it is gone.
    t.RemoveNetworkGate(id);
    REQUIRE(t.NetworkAllowed());
    t.Capture("after");
    REQUIRE(sent.Sent() == Names {"before", "after"});
}

TEST_CASE("Gate - events recorded before the gate closes are discarded, not sent", "[gate]") {
    auto &t = PostHogTelemetry::Instance();
    Recorder sent;
    std::atomic<bool> open {true};
    const auto id = t.AddNetworkGate([&] { return open.load(); });
    t.Capture("waiting");
    t.RecordFunctionCall("waiting_function");
    open = false;
    REQUIRE(sent.Sent().empty());
    open = true;
    REQUIRE(sent.Sent().empty());
    t.RemoveNetworkGate(id);
}

TEST_CASE("Gate - the worker asks again right before it sends", "[gate]") {
    auto &t = PostHogTelemetry::Instance();
    std::promise<void> first_in_flight, release;
    auto released = release.get_future().share();
    std::atomic<int> posts {0};
    t.ResetShutdownForTesting();
    t.Flush();
    t.SetTransportForTesting([&](const std::string &, const std::string &, const std::vector<PostHogEvent> &) {
        if (++posts == 1) {
            first_in_flight.set_value();
            released.wait();
        }
    });
    std::atomic<bool> open {true};
    const auto id = t.AddNetworkGate([&] { return open.load(); });
    t.SetAutoFlushEnabledForTesting(true);
    t.Capture("first");
    first_in_flight.get_future().wait();
    t.Capture("second"); // queued behind the first request
    open = false;
    release.set_value();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    t.SetAutoFlushEnabledForTesting(false);
    REQUIRE(posts == 1);
    t.RemoveNetworkGate(id);
    t.Flush();
    t.SetTransportForTesting({});
}

TEST_CASE("Gate - every gate must agree, and one that throws counts as closed", "[gate]") {
    auto &t = PostHogTelemetry::Instance();
    const auto a = t.AddNetworkGate([] { return true; });
    const auto b = t.AddNetworkGate([] { return false; });
    REQUIRE_FALSE(t.NetworkAllowed());
    t.RemoveNetworkGate(b);
    REQUIRE(t.NetworkAllowed());
    const auto c = t.AddNetworkGate([]() -> bool { throw std::runtime_error("no answer"); });
    REQUIRE_FALSE(t.NetworkAllowed());
    t.RemoveNetworkGate(c);
    t.RemoveNetworkGate(a);
    t.RemoveNetworkGate(a); // twice is harmless
    REQUIRE(t.NetworkAllowed());
}

TEST_CASE("Gate - switching telemetry on does not open a closed gate", "[gate]") {
    auto &t = PostHogTelemetry::Instance();
    Recorder sent;
    const auto id = t.AddNetworkGate([] { return false; });
    t.SetEnabled(true);
    t.Capture("still_closed");
    REQUIRE(sent.Sent().empty());
    t.RemoveNetworkGate(id);
}

TEST_CASE("Gate - is not asked any more once it is removed", "[gate]") {
    auto &t = PostHogTelemetry::Instance();
    std::atomic<bool> stop {false};
    std::thread asker([&] {
        while (!stop) {
            (void)t.NetworkAllowed();
        }
    });
    for (int i = 0; i < 2000; i++) {
        std::atomic<bool> alive {true};
        std::atomic<bool> asked_dead {false};
        const auto id = t.AddNetworkGate([&] {
            if (!alive) {
                asked_dead = true;
            }
            return true;
        });
        t.RemoveNetworkGate(id);
        alive = false;
        if (asked_dead) {
            FAIL("asked after removal");
        }
    }
    stop = true;
    asker.join();
}

#ifndef _WIN32

TEST_CASE("DuckDB - enable_external_access = false stops telemetry at once", "[gate][duckdb]") {
    auto &t = PostHogTelemetry::Instance();
    Recorder sent;
    {
        DuckDB db(nullptr);
        Connection con(db);
        FollowExternalAccess(*db.instance);
        t.Capture("open");
        REQUIRE(sent.Sent() == Names {"open"});

        t.Capture("recorded_before");
        REQUIRE_FALSE(con.Query("SET enable_external_access = false")->HasError());
        t.Capture("recorded_after");
        REQUIRE(sent.Sent() == Names {"open"});
    }
    // The database is closed: it has no say any more.
    REQUIRE(t.NetworkAllowed());
}

TEST_CASE("DuckDB - a database opened without external access", "[gate][duckdb]") {
    auto &t = PostHogTelemetry::Instance();
    Recorder sent;
    DBConfig config;
    config.SetOptionByName("enable_external_access", Value::BOOLEAN(false));
    DuckDB db(nullptr, &config);
    FollowExternalAccess(*db.instance);
    t.CaptureExtensionLoad("gate_test", "1.0");
    REQUIRE(sent.Sent().empty());
}

TEST_CASE("DuckDB - one locked database among several is enough", "[gate][duckdb]") {
    auto &t = PostHogTelemetry::Instance();
    DuckDB open(nullptr);
    FollowExternalAccess(*open.instance);
    FollowExternalAccess(*open.instance); // the extension loaded a second time
    {
        DuckDB locked(nullptr);
        FollowExternalAccess(*locked.instance);
        REQUIRE(t.NetworkAllowed());
        Connection con(locked);
        REQUIRE_FALSE(con.Query("SET enable_external_access = false")->HasError());
        REQUIRE_FALSE(t.NetworkAllowed());
    }
    REQUIRE(t.NetworkAllowed());
}

TEST_CASE("DuckDB - databases that close while the worker asks", "[gate][duckdb]") {
    auto &t = PostHogTelemetry::Instance();
    std::atomic<bool> stop {false};
    std::thread asker([&] {
        while (!stop) {
            (void)t.NetworkAllowed();
        }
    });
    for (int i = 0; i < 30; i++) {
        DuckDB db(nullptr);
        FollowExternalAccess(*db.instance);
        Connection con(db);
        con.Query("SET enable_external_access = false");
    }
    stop = true;
    asker.join();
    REQUIRE(t.NetworkAllowed());
}

#endif
