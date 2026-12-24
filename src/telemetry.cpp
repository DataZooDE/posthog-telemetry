#define NOMINMAX

#include "telemetry.hpp"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include <openssl/ssl.h>

#ifndef _WIN32
#include <csignal>
#include <sys/socket.h>
#endif

#ifdef __linux__
#include <unistd.h>
#include <dirent.h>
#endif

#ifdef _WIN32
#include <iomanip>
#include <sstream>
#include <winsock2.h>
#include <iphlpapi.h>
#ifndef _MSC_VER
#define _MSC_VER 1936
#endif
#endif

#ifdef __APPLE__
#include <iostream>
#include <stdexcept>
#include <ifaddrs.h>
#include <net/if.h>
#include <net/if_dl.h>
#include <cstring>
#include <IOKit/IOKitLib.h>
#include <CoreFoundation/CoreFoundation.h>
#endif

#define CPPHTTPLIB_OPENSSL_SUPPORT
#include "httplib.hpp"
#include <openssl/sha.h>

namespace duckdb {

static std::string FormatStr(const char* fmt, ...) {
    va_list args;
    va_start(args, fmt);
    int n = std::vsnprintf(nullptr, 0, fmt, args);
    va_end(args);
    std::string buf(n + 1, '\0');
    va_start(args, fmt);
    std::vsnprintf(&buf[0], n + 1, fmt, args);
    va_end(args);
    buf.resize(n);
    return buf;
}

static std::string DetectPlatform() {
#if   defined(_WIN32) && defined(_M_ARM64)
    return "windows_arm64";
#elif defined(_WIN32)
    return "windows_amd64";
#elif defined(__APPLE__) && defined(__arm64__)
    return "osx_arm64";
#elif defined(__APPLE__)
    return "osx_amd64";
#elif defined(__linux__) && defined(__aarch64__)
    return "linux_arm64";
#elif defined(__linux__)
    return "linux_amd64";
#else
    return "unknown";
#endif
}

// os / arch split for breakdowns (the envelope keeps `platform` too, for
// continuity with existing dashboards).
static std::string ComputeOs()
{
#if   defined(_WIN32)
    return "windows";
#elif defined(__APPLE__)
    return "macos";
#elif defined(__linux__)
    return "linux";
#else
    return "unknown";
#endif
}

static std::string ComputeArch()
{
#if   defined(__aarch64__) || defined(_M_ARM64) || defined(__arm64__)
    return "arm64";
#elif defined(__x86_64__) || defined(_M_X64) || defined(__amd64__)
    return "amd64";
#else
    return "unknown";
#endif
}

// True when a well-known CI environment variable is present and truthy.
//
// `LINUX_CI_IN_DOCKER` is not a general convention -- it is duckdb/extension-ci-tools'
// own marker -- and it is here because without it a DuckDB extension's Linux CI is
// invisible. Those jobs build and test inside a container that receives only an
// explicit env file, and that file carries none of the eight standard names. So the
// runs that do most of the testing reported `is_ci: false` and their events were
// indistinguishable from a customer's. The marker was already being set on every such
// run; it was simply not being read.
//
// It is read as a *value*, like every name here: the same pipeline sets it to `0` on
// its native (non-container) steps, which reach CI status through `CI` and
// `GITHUB_ACTIONS` instead.
static bool ComputeCI()
{
    static const char* const vars[] = {
        "CI", "GITHUB_ACTIONS", "GITLAB_CI", "BUILDKITE",
        "JENKINS_URL", "TEAMCITY_VERSION", "TF_BUILD", "CIRCLECI",
        "LINUX_CI_IN_DOCKER"};
    for (const char* name : vars) {
        const char* val = std::getenv(name);
        if (val && *val) {
            std::string v(val);
            if (v != "false" && v != "0") {
                return true;
            }
        }
    }
    return false;
}

// True when the CI opt-in `DATAZOO_TELEMETRY_IN_CI` is set to 1/true/yes.
//
// By default a detected CI environment sends nothing at all (see
// PostHogTelemetry::SuppressedInCI): CI runs are not product usage, and tagging
// them `is_ci: true` still shipped every test-suite event. A project that does
// want CI events (e.g. to verify its own telemetry wiring) opts in with this
// variable, and gets the previous behaviour: events are sent, tagged `is_ci`.
static bool ComputeCIOptIn()
{
    const char* val = std::getenv("DATAZOO_TELEMETRY_IN_CI");
    if (!val) {
        return false;
    }
    std::string v(val);
    return v == "1" || v == "true" || v == "yes";
}

// True when running inside a container. Cheap file probes; cached once since a
// process cannot migrate in or out of a container.
static bool ComputeContainer()
{
#ifdef __linux__
    if (access("/.dockerenv", F_OK) == 0) {
        return true;
    }
    std::ifstream f("/proc/1/cgroup");
    std::string line;
    while (std::getline(f, line)) {
        if (line.find("docker")     != std::string::npos ||
            line.find("kubepods")   != std::string::npos ||
            line.find("containerd") != std::string::npos ||
            line.find("libpod")     != std::string::npos) {
            return true;
        }
    }
    return false;
#else
    return false;
#endif
}

static std::string GenerateSessionId()
{
    std::random_device rd;
    std::mt19937_64 gen(rd());
    std::uniform_int_distribution<uint64_t> dist;
    uint64_t a = dist(gen);
    uint64_t b = dist(gen);
    char buf[37];
    std::snprintf(buf, sizeof(buf), "%08x-%04x-%04x-%04x-%012llx",
                  static_cast<unsigned>(a >> 32),
                  static_cast<unsigned>((a >> 16) & 0xFFFF),
                  static_cast<unsigned>(a & 0xFFFF),
                  static_cast<unsigned>(b >> 48),
                  static_cast<unsigned long long>(b & 0xFFFFFFFFFFFFULL));
    return std::string(buf);
}

// Maximum length of any string property value that leaves the process. This is
// the load-bearing cardinality/PII guard: even if a caller accidentally passes
// a table name, SQL text, or free-form message, only a bounded prefix escapes.
static constexpr size_t kMaxPropertyValueLen = 512;

static void ClampProperty(PropertyValue &v)
{
    if (v.kind == PropertyValue::Kind::String && v.s.size() > kMaxPropertyValueLen) {
        // Truncate to the largest UTF-8 char boundary <= the limit so we never
        // emit a half-character (which would be invalid JSON). If the byte at
        // the cut is a continuation byte (10xxxxxx), back up to the lead byte.
        size_t n = kMaxPropertyValueLen;
        while (n > 0 && (static_cast<unsigned char>(v.s[n]) & 0xC0) == 0x80) {
            n--;
        }
        v.s.resize(n);
    }
}

// Escape and quote an arbitrary byte string as a JSON string literal. Handles
// embedded NULs and control characters; UTF-8 continuation bytes (>= 0x20) pass
// through untouched. Never throws.
static std::string EscapeJsonString(const std::string& in)
{
    std::string out;
    out.reserve(in.size() + 2);
    out += '"';
    for (unsigned char c : in) {
        switch (c) {
            case '"':  out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\b': out += "\\b";  break;
            case '\f': out += "\\f";  break;
            case '\n': out += "\\n";  break;
            case '\r': out += "\\r";  break;
            case '\t': out += "\\t";  break;
            default:
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    out += buf;
                } else {
                    out += static_cast<char>(c);
                }
        }
    }
    out += '"';
    return out;
}

std::string PropertyValue::ToJson() const
{
    switch (kind) {
        case Kind::Bool:
            return b ? "true" : "false";
        case Kind::Int:
            return std::to_string(i);
        case Kind::UInt:
            return std::to_string(u);
        case Kind::Double: {
            // JSON has no NaN/Inf; emit 0 rather than invalid JSON.
            if (!(d == d) || d == std::numeric_limits<double>::infinity() ||
                d == -std::numeric_limits<double>::infinity()) {
                return "0";
            }
            char buf[32];
            std::snprintf(buf, sizeof(buf), "%.17g", d);
            // snprintf's decimal point is locale-dependent (e.g. "1,5" under a
            // de_DE/fr_FR LC_NUMERIC), which would emit invalid JSON. %g never
            // uses grouping, so the only such char is the decimal separator —
            // normalise it back to '.'.
            for (char* p = buf; *p; ++p) {
                if (*p == ',') *p = '.';
            }
            return std::string(buf);
        }
        case Kind::Json:
            return s;  // already-valid JSON fragment, emitted verbatim
        case Kind::String:
        default:
            return EscapeJsonString(s);
    }
}

// Serialise a PropertyMap as a JSON object. Shared by event serialization and
// group-set construction.
static std::string PropertyMapToJson(const PropertyMap &props)
{
    std::string json = "{";
    bool first = true;
    for (auto &kv : props) {
        if (!first) {
            json += ",";
        }
        json += EscapeJsonString(kv.first);
        json += ": ";
        json += kv.second.ToJson();
        first = false;
    }
    json += "}";
    return json;
}

std::string PostHogEvent::GetPropertiesJson() const
{
    return PropertyMapToJson(properties);
}

std::string PostHogEvent::GetNowISO8601() const
{
    std::time_t t = std::time(nullptr);
    std::tm tm{};
    // Use UTC (the "Z" suffix asserts UTC) via the reentrant converter — this is
    // now called from multiple threads, so the shared-static std::gmtime/
    // std::localtime would be a data race, and localtime would also be wrong by
    // the machine's timezone offset.
#ifdef _WIN32
    gmtime_s(&tm, &t);
#else
    gmtime_r(&t, &tm);
#endif
    char buffer[32];
    std::strftime(buffer, sizeof(buffer), "%FT%TZ", &tm);
    return std::string(buffer);
}

// Default ingestion host. eu.i.posthog.com is PostHog's EU *ingestion* endpoint
// (verified: /batch/ returns 200 directly, no redirect). SetHost() points at a
// self-hosted / US / other host in one line.
static const char* const kDefaultHost = "https://eu.i.posthog.com";

static bool TelemetryDisabledByEnv()
{
    // Detected CI without the explicit opt-in: nothing leaves the machine.
    // Checked first because it is a cached lookup (no getenv per batch).
    if (PostHogTelemetry::SuppressedInCI()) {
        return true;
    }
    const char* disable_telemetry = std::getenv("DATAZOO_DISABLE_TELEMETRY");
    return disable_telemetry && (std::string(disable_telemetry) == "1" ||
                                 std::string(disable_telemetry) == "true" ||
                                 std::string(disable_telemetry) == "yes");
}

// Keeps a write to a connection the server has closed from ending the host
// process. OpenSSL writes with write(), which then raises SIGPIPE, and the
// default action of that signal terminates the process. While this object lives
// the signal is blocked for the calling thread only; one raised meanwhile is
// taken back, so that the caller's own signal handling is left as it was.
// macOS sends SIGPIPE to the process rather than the thread: there the socket is
// told not to raise it (see PostOneChunk). Windows has no such signal.
class SigpipeGuard {
public:
#if !defined(_WIN32) && !defined(__APPLE__)
    SigpipeGuard() {
        sigset_t pending;
        sigpending(&pending);
        _was_pending = sigismember(&pending, SIGPIPE) == 1;
        sigemptyset(&_pipe);
        sigaddset(&_pipe, SIGPIPE);
        _blocked = pthread_sigmask(SIG_BLOCK, &_pipe, &_before) == 0;
    }
    ~SigpipeGuard() {
        if (!_blocked) {
            return;
        }
        if (!_was_pending) {
            const timespec now = {0, 0};
            while (sigtimedwait(&_pipe, nullptr, &now) == -1 && errno == EINTR) {
            }
        }
        pthread_sigmask(SIG_SETMASK, &_before, nullptr);
    }

private:
    sigset_t _pipe, _before;
    bool _was_pending = false;
    bool _blocked = false;
#else
    SigpipeGuard() {}
#endif

public:
    SigpipeGuard(const SigpipeGuard&) = delete;
    SigpipeGuard& operator=(const SigpipeGuard&) = delete;
};

// POST events[begin, end) as one {api_key, batch:[…]} request. Best-effort.
static void PostOneChunk(const std::string &api_key, const std::string &host,
                         const std::vector<PostHogEvent> &events,
                         size_t begin, size_t end)
{
    std::string batch;
    for (size_t i = begin; i < end; i++) {
        const PostHogEvent &e = events[i];
        if (i != begin) {
            batch += ",";
        }
        // Prefer the capture-time timestamp; fall back to now for events built
        // without one (e.g. direct PostHogEvent construction in tests).
        const std::string ts = e.timestamp.empty() ? e.GetNowISO8601() : e.timestamp;
        batch += "{\"event\":"        + EscapeJsonString(e.event_name);
        batch += ",\"distinct_id\":"  + EscapeJsonString(e.distinct_id);
        batch += ",\"properties\":"   + e.GetPropertiesJson();
        batch += ",\"timestamp\":"    + EscapeJsonString(ts);
        batch += "}";
    }
    std::string payload = "{\"api_key\":" + EscapeJsonString(api_key) +
                          ",\"batch\":[" + batch + "]}";

    // Before the client, so that it outlives it: closing a TLS connection writes too.
    SigpipeGuard no_sigpipe;
    try {
        std::string h = host.empty() ? kDefaultHost : host;
        auto cli = duckdb_httplib_openssl::Client(h.c_str());
        if (cli.is_valid() == false) {
            return;
        }
        // Short timeouts so the worker thread doesn't outlive DuckDB's shutdown
        // sequence.  In short-lived processes (smoke tests, unit tests) the SSL
        // teardown in dlclose() context crashes if the thread is still mid-request
        // when the extension is unloaded.  Best-effort telemetry is acceptable.
        cli.set_connection_timeout(3);
        cli.set_read_timeout(3);
        cli.set_write_timeout(3);
#ifdef __APPLE__
        cli.set_socket_options([](int sock) {
            int on = 1;
            setsockopt(sock, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
        });
#endif
        auto res = cli.Post("/batch/", payload, "application/json");
        (void)res;
        cli.stop();
    } catch (...) {
        return;
    }
}

// Coalesced transport: POST N events to host + "/batch/". Splits large batches
// into bounded chunks so one request never exceeds PostHog's payload limit (a
// backlog accumulated during a network outage would otherwise be rejected
// wholesale). This is the only place that touches the network. Never throws.
void PostHogProcessBatch(const std::string &api_key, const std::string &host,
                         const std::vector<PostHogEvent> &events)
{
    if (TelemetryDisabledByEnv() || events.empty()) {
        return;
    }
    static constexpr size_t kMaxEventsPerPost = 250;
    for (size_t i = 0; i < events.size(); i += kMaxEventsPerPost) {
        if (!PostHogTelemetry::Instance().NetworkAllowed()) {
            return;  // also between two requests of a long backlog
        }
        size_t end = std::min(i + kMaxEventsPerPost, events.size());
        PostOneChunk(api_key, host, events, i, end);
    }
}

// Single-event convenience (kept for back-compat / direct tests).
void PostHogProcess(const std::string api_key, const PostHogEvent &event)
{
    PostHogProcessBatch(api_key, kDefaultHost, {event});
}

// PostHogTelemetry Implementation --------------------------------------------------------

PostHogTelemetry::PostHogTelemetry()
    : _telemetry_enabled(true),
      _shutdown_requested(false),
      _api_key("phc_t3wwRLtpyEmLHYaZCSszG0MqVr74J6wnCrj9D41zk2t"),
      _queue(nullptr)
{  }

PostHogTelemetry::~PostHogTelemetry()
{
    Shutdown();
}

void PostHogTelemetry::Shutdown()
{
    std::shared_ptr<TelemetryTaskQueue<int>> queue;
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        _shutdown_requested = true;
        _telemetry_enabled = false;
        queue = std::move(_queue);
    }
    if (queue) {
        queue->Stop();  // discards pending tasks + joins the worker
    }
    // Drop any buffered work so nothing is enriched/sent after teardown starts.
    {
        std::lock_guard<std::mutex> b(_batch_lock);
        _pending.clear();
        _flush_scheduled = false;
    }
    {
        std::lock_guard<std::mutex> a(_agg_lock);
        _function_stats.clear();
        _recorded_since_flush = 0;
    }
}

// True only when telemetry may do work. Cheap gate used before any enrichment,
// grouping, aggregate drain, or send so nothing runs during atexit teardown or
// after a runtime opt-out.
bool PostHogTelemetry::CanAcceptTelemetry()
{
    if (SuppressedInCI() || !NetworkAllowed()) {
        return false;
    }
    std::lock_guard<std::mutex> t(_thread_lock);
    return !_shutdown_requested && _telemetry_enabled;
}

PostHogTelemetry& PostHogTelemetry::Instance()
{
    static PostHogTelemetry* instance = []() {
        // Prime the cached environment lookups (CI detection + CI opt-in) once,
        // at first use -- normally extension load, before the host has spawned
        // query threads -- so later events never call std::getenv concurrently
        // with a host setenv/putenv.
        (void)SuppressedInCI();
        OPENSSL_init_ssl(0, nullptr);
        // Construct (and discard) a client once so httplib's function-local
        // statics — notably the URL-parsing regex in the Client constructor —
        // are initialized before the atexit handler below is registered.
        // Statics initialized later than the handler are destroyed before it
        // runs, and an in-flight POST at process exit would touch them dead.
        // No network I/O happens here; the constructor only parses the URL.
        { duckdb_httplib_openssl::Client warmup(kDefaultHost); }
        auto *telemetry = new PostHogTelemetry();
        std::atexit(&PostHogTelemetry::ShutdownAtExit);
        return telemetry;
    }();
    return *instance;
}

// True while Windows tears the process down (ExitProcess): every other thread
// has already been terminated and DLLs are being detached. Always false
// elsewhere.
static bool ProcessTerminationInProgress()
{
#ifdef _WIN32
    using Fn = BOOLEAN(WINAPI *)();
    static Fn fn = reinterpret_cast<Fn>(
        reinterpret_cast<void *>(GetProcAddress(GetModuleHandleA("ntdll.dll"), "RtlDllShutdownInProgress")));
    return fn && fn();
#else
    return false;
#endif
}

void PostHogTelemetry::ShutdownAtExit()
{
    if (ProcessTerminationInProgress()) {
        // The atexit handler of a DLL (an extension loaded with LOAD) runs in
        // DLL_PROCESS_DETACH, after ExitProcess has killed the worker thread.
        // With winpthreads (MinGW) the killed worker can leave the condition
        // variable's internal lock taken, so notify, join or destroy it would
        // block forever and the process never exits. Touch no lock or
        // condition variable: leak the queue and let the OS reclaim it.
        new std::shared_ptr<TelemetryTaskQueue<int>>(std::move(Instance()._queue));
        return;
    }
    Instance().Shutdown();
}

void PostHogTelemetry::Cleanup()
{
    // Same teardown as the atexit path: stop+join the worker and drop buffered
    // work. Safe to call before dlclose and idempotent (Shutdown re-runs are a
    // no-op — the queue is already moved out).
    Instance().Shutdown();
}

void PostHogTelemetry::ResetShutdownForTesting()
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _shutdown_requested = false;
    _telemetry_enabled = true;
    // _queue was moved out by Shutdown(); the next capture lazily recreates it.
}

// Must be called under _thread_lock. Starts the background worker queue lazily.
void PostHogTelemetry::EnsureQueueInitialized()
{
    if (!_queue) {
        _queue = std::make_shared<TelemetryTaskQueue<int>>();
    }
}

// Upper bound on the in-memory buffer so a stalled worker (network outage) can't
// grow it without limit and OOM the host. Excess events are dropped (best-effort
// telemetry) rather than crashing the program.
static constexpr size_t kMaxPendingEvents = 10000;

void PostHogTelemetry::BufferEvent(const PostHogEvent &enriched)
{
    if (SuppressedInCI()) {
        return;  // detected CI, no opt-in: never queue anything
    }
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        if (_shutdown_requested || !_telemetry_enabled) {
            return;
        }
        EnsureQueueInitialized();
    }
    std::lock_guard<std::mutex> b(_batch_lock);
    if (_pending.size() >= kMaxPendingEvents) {
        return;  // backpressure: drop rather than risk OOM in the host
    }
    _pending.push_back(enriched);
}

void PostHogTelemetry::EnqueueTelemetryEvent(const PostHogEvent &event)
{
    // Piggyback: drain any pending function aggregates into the same batch so
    // they ride along with promptly-sent regular events. This ships function
    // stats for interleaved workloads without waiting for the volume threshold
    // or an explicit Flush(). (FlushFunctionAggregates uses BufferEvent, not
    // this method, so there's no recursion.)
    if (_auto_flush.load()) {
        BufferFunctionAggregates();
    }

    // Merge the common envelope in exactly one place (EnrichEvent/BuildEnvelope
    // acquire _thread_lock themselves), buffer it, then schedule a prompt send.
    BufferEvent(EnrichEvent(event));

    if (_auto_flush.load()) {
        ScheduleSend();
    }
}

// Schedule at most one drain task. If a task is already queued/running, new
// events just append to _pending and the existing task picks them up — so the
// worker queue stays O(1) tasks no matter how fast captures arrive.
void PostHogTelemetry::ScheduleSend()
{
    {
        std::lock_guard<std::mutex> b(_batch_lock);
        if (_flush_scheduled || _pending.empty()) {
            return;
        }
        _flush_scheduled = true;
    }
    std::lock_guard<std::mutex> t(_thread_lock);
    if (_shutdown_requested || !_telemetry_enabled || SuppressedInCI()) {
        std::lock_guard<std::mutex> b(_batch_lock);
        _flush_scheduled = false;   // won't run; let a later attempt reschedule
        return;
    }
    EnsureQueueInitialized();
    _queue->EnqueueTask([this](int) { DrainAndSend(); }, 0);
}

// Worker task body: swap the buffer and POST it as one /batch/ request. `this`
// is the leaked singleton, valid for the whole process; the worker is stopped
// before nothing else, so no lifetime issue.
void PostHogTelemetry::DrainAndSend()
{
    std::vector<PostHogEvent> batch;
    {
        std::lock_guard<std::mutex> b(_batch_lock);
        _flush_scheduled = false;
        if (_pending.empty()) {
            return;
        }
        batch.swap(_pending);
    }
    if (!NetworkAllowed()) {
        return;  // forbidden since the events were recorded: discard them
    }

    std::string api_key, host;
    std::function<void(const std::string&, const std::string&,
                       const std::vector<PostHogEvent>&)> transport;
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        if (_shutdown_requested || !_telemetry_enabled || SuppressedInCI()) {
            return;  // opted out / tearing down / CI: discard the swapped batch
        }
        api_key   = _api_key;
        host      = _host.empty() ? kDefaultHost : _host;
        transport = _transport;
    }
    if (transport) {
        transport(api_key, host, batch);
    } else {
        PostHogProcessBatch(api_key, host, batch);
    }
}

// CI status can't change within a process run, so compute it once and cache it.
// This avoids scanning 8 env vars per event and — more importantly — avoids
// calling std::getenv on every event, which is a data race against a concurrent
// std::setenv/putenv in the host. Tests reset the cache to fake the environment.
static std::atomic<int> g_ci_cache{-1};  // -1 = uncomputed, 0/1 = value
// Same pattern for the DATAZOO_TELEMETRY_IN_CI opt-in.
static std::atomic<int> g_ci_optin_cache{-1};

bool PostHogTelemetry::DetectCI()
{
    int c = g_ci_cache.load();
    if (c < 0) {
        c = ComputeCI() ? 1 : 0;
        g_ci_cache.store(c);
    }
    return c != 0;
}

bool PostHogTelemetry::DetectCIOptIn()
{
    int c = g_ci_optin_cache.load();
    if (c < 0) {
        c = ComputeCIOptIn() ? 1 : 0;
        g_ci_optin_cache.store(c);
    }
    return c != 0;
}

bool PostHogTelemetry::SuppressedInCI()
{
    return DetectCI() && !DetectCIOptIn();
}

void PostHogTelemetry::ResetDetectionCacheForTesting()
{
    g_ci_cache.store(-1);
    g_ci_optin_cache.store(-1);
}

bool PostHogTelemetry::DetectContainer()
{
    static bool cached = ComputeContainer();
    return cached;
}

const std::string& PostHogTelemetry::DetectOs()
{
    static const std::string os = ComputeOs();
    return os;
}

const std::string& PostHogTelemetry::DetectArch()
{
    static const std::string arch = ComputeArch();
    return arch;
}

std::string PostHogTelemetry::GetSessionId()
{
    static std::string id = GenerateSessionId();
    return id;
}

void PostHogTelemetry::SetProduct(const std::string& name,
                                  const std::string& version,
                                  const std::string& edition)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _product = name;
    _product_version = version;
    _product_edition = edition;
}

PropertyMap PostHogTelemetry::BuildEnvelope() const
{
    std::string product, product_version, product_edition, duckdb_version, platform;
    std::string groups_json;
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        product         = _product.empty() ? _extension_name : _product;
        product_version = _product_version;
        product_edition = _product_edition.empty() ? "oss" : _product_edition;
        duckdb_version  = _duckdb_version.empty() ? "unknown" : _duckdb_version;
        platform        = _duckdb_platform.empty() ? DetectPlatform() : _duckdb_platform;
        if (!_groups.empty()) {
            groups_json = "{";
            bool first = true;
            for (auto &g : _groups) {
                if (!first) groups_json += ",";
                groups_json += EscapeJsonString(g.first) + ":" + EscapeJsonString(g.second);
                first = false;
            }
            groups_json += "}";
        }
    }

    const bool is_ci = DetectCI();
    const std::string identity_source = GetIdentitySource();

    PropertyMap env;
    env["product"]          = product;
    env["product_version"]  = product_version;
    env["product_edition"]  = product_edition;
    env["duckdb_version"]   = duckdb_version;
    env["os"]               = DetectOs();
    env["arch"]             = DetectArch();
    env["platform"]         = platform;
    env["is_ci"]            = is_ci;                // JSON bool
    env["is_container"]     = DetectContainer();    // JSON bool
    env["telemetry_schema"] = 2;                    // JSON number
    env["$session_id"]      = GetSessionId();
    env["identity_source"]  = identity_source;      // machine_id | mac | ephemeral
    // Don't create/merge a PostHog Person for events that can't be a returning
    // user: ephemeral identity (no stable hardware id → per-process) or CI runs.
    // They stay queryable but never pollute Person analytics or the Person DB.
    if (identity_source == "ephemeral" || is_ci) {
        env["$process_person_profile"] = false;
    }
    if (!groups_json.empty()) {
        env["$groups"] = PropertyValue::Json(groups_json);  // nested object
    }
    return env;
}

PostHogEvent PostHogTelemetry::EnrichEvent(const PostHogEvent &event) const
{
    PostHogEvent enriched = event;
    // Stamp the capture time now so buffered/coalesced events keep their real
    // occurrence time instead of the flush time. Respect a pre-set timestamp.
    if (enriched.timestamp.empty()) {
        enriched.timestamp = enriched.GetNowISO8601();
    }
    PropertyMap env = BuildEnvelope();
    // Envelope fills only keys the event did not already set: event-specific
    // properties win on collision.
    for (auto &kv : env) {
        enriched.properties.emplace(kv.first, kv.second);
    }
    for (auto &kv : enriched.properties) {
        ClampProperty(kv.second);
    }
    return enriched;
}

PostHogEvent PostHogTelemetry::BuildEventForTesting(const std::string& event_name,
                                                    PropertyMap props)
{
    PostHogEvent event = { event_name, GetDistinctId(), std::move(props), "" };
    return EnrichEvent(event);
}

void PostHogTelemetry::Capture(const std::string& event, PropertyMap props)
{
    // The single choke point for the runtime enabled flag; all the convenience
    // wrappers route through here. The DATAZOO_DISABLE_TELEMETRY opt-out is
    // enforced at the transport (PostHogProcessBatch) so it is a hard
    // "nothing leaves the machine" guarantee regardless of this path.
    if (!_telemetry_enabled || SuppressedInCI() || !NetworkAllowed()) {
        return;
    }
    PostHogEvent ev = { event, GetDistinctId(), std::move(props), "" };
    EnqueueTelemetryEvent(ev);
}

void PostHogTelemetry::CaptureFeature(const std::string& feature, PropertyMap props)
{
    props["feature"] = feature;
    Capture("feature_used", std::move(props));
}

void PostHogTelemetry::CaptureError(const std::string& error_class, PropertyMap props)
{
    // error_class must be an enumerated class, never a free-form message; the
    // length clamp is a backstop but callers are responsible for the contract.
    props["error_class"] = error_class;

    // PostHog's error-tracking ingestion requires $exception_list on every
    // $exception event; without it the pipeline rejects the event (stamping
    // $cymbal_errors) and no Error Tracking issue is ever created. A minimal
    // {type, value} entry is enough to form issues — no stack trace is
    // captured by design. emplace: a caller-supplied richer list wins.
    props.emplace("$exception_list",
                  PropertyValue::Json("[{\"type\":" + EscapeJsonString(error_class) +
                                      ",\"value\":" + EscapeJsonString(error_class) + "}]"));

    // Scope issue grouping per product: with identical type/value, PostHog
    // would otherwise merge e.g. erpl's and flapi's auth_error into one
    // cross-product issue.
    std::string product;
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        product = _product.empty() ? _extension_name : _product;
    }
    if (!product.empty()) {
        props.emplace("$exception_fingerprint", product + "/" + error_class);
    }

    Capture("$exception", std::move(props));
}

void PostHogTelemetry::AssociateGroup(const std::string& type,
                                      const std::string& key,
                                      PropertyMap props)
{
    // Bound the set values (defence-in-depth against accidental PII).
    for (auto& kv : props) {
        ClampProperty(kv.second);
    }

    // Record the mapping so later events carry $groups even if we don't emit a
    // $groupidentify right now.
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        _groups[type] = key;
    }

    // Only mark the group identified when we can actually emit the
    // $groupidentify; otherwise a disabled-at-associate-time group would be
    // permanently suppressed and never re-identified once telemetry is enabled.
    if (!_telemetry_enabled || SuppressedInCI() || !NetworkAllowed()) {
        return;
    }

    bool need_identify = false;
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        // The 0x1f unit separator can't appear in a well-formed type/key.
        std::string composite = type + "\x1f" + key;
        // Defensive cap: a long-running server servicing many distinct accounts
        // could otherwise grow this set without bound. Beyond the cap we simply
        // re-emit $groupidentify (cheap) rather than leak memory tracking it.
        static constexpr size_t kMaxIdentifiedGroups = 10000;
        if (_identified_groups.size() >= kMaxIdentifiedGroups) {
            need_identify = (_identified_groups.count(composite) == 0);
        } else {
            need_identify = _identified_groups.insert(composite).second;
        }
    }

    if (need_identify) {
        PropertyMap gi;
        gi["$group_type"] = type;
        gi["$group_key"]  = key;
        gi["$group_set"]  = PropertyValue::Json(PropertyMapToJson(props));
        Capture("$groupidentify", std::move(gi));
    }
}

void PostHogTelemetry::CaptureExtensionLoad(const std::string& extension_name,
                                            const std::string& extension_version)
{
    // Store extension name as default for CaptureFunctionExecution
    SetExtensionName(extension_name);

    // Do no further telemetry work (machine-id hashing, group mutation, capture)
    // when disabled or shutting down.
    if (!CanAcceptTelemetry()) {
        return;
    }

    // Attribute this install to a `deployment` group (machine hash) so
    // deployment-level analytics work out of the box, no call-site edits.
    AssociateGroup("deployment", GetDistinctId());

    PropertyMap props;
    props["extension_name"]     = extension_name;
    props["extension_version"]  = extension_version;
    props["extension_platform"] = GetDuckDBPlatform();

    Capture("extension_loaded", props);   // new schema name
    Capture("extension_load", props);     // legacy dual-emit for one release
}

void PostHogTelemetry::CaptureApplicationStart(const std::string& app_name,
                                               const std::string& app_version)
{
    PropertyMap props;
    props["app_name"]    = app_name;
    props["app_version"] = app_version;
    Capture("application_start", props);
}

void PostHogTelemetry::CaptureApplicationStop(const std::string& app_name,
                                              const std::string& app_version)
{
    PropertyMap props;
    props["app_name"]    = app_name;
    props["app_version"] = app_version;
    Capture("application_stop", props);
}

// Overload 1: Explicit extension_name.
// Deprecated shim: per-call function events were a firehose. Route into the
// aggregator; one aggregated `function_executed` event per function is emitted
// on flush (see FlushFunctionAggregates). extension_name/function_version are
// no longer carried by the aggregated event.
void PostHogTelemetry::CaptureFunctionExecution(const std::string& function_name,
                                                const std::string& /*extension_name*/,
                                                const std::string& /*function_version*/)
{
    RecordFunctionCall(function_name);
}

// Overload 2: Uses stored default extension_name
void PostHogTelemetry::CaptureFunctionExecution(const std::string& function_name,
                                                const std::string& /*function_version*/)
{
    RecordFunctionCall(function_name);
}

void PostHogTelemetry::SetSampling(double rate)
{
    if (!std::isfinite(rate)) rate = 1.0;   // NaN/Inf -> record everything (safe default)
    if (rate < 0.0) rate = 0.0;
    if (rate > 1.0) rate = 1.0;
    std::lock_guard<std::mutex> lock(_agg_lock);
    _sampling_rate = rate;
    // Derive the integer decimation stride once and stamp the *effective* rate
    // (1/stride), not the requested rate, so scaled-up counts are exact.
    if (rate >= 1.0) {
        _sample_stride = 1;
        _effective_sample_rate = 1.0;
    } else if (rate <= 0.0) {
        _sample_stride = 0;            // 0 => drop everything
        _effective_sample_rate = 0.0;
    } else {
        // Clamp before the double->uint64 cast: a tiny rate makes 1/rate exceed
        // UINT64_MAX, where the cast is UB and can wrap to 0 -> stride 1 -> a
        // full firehose (the opposite of what was asked). Cap the stride instead.
        double inv = 1.0 / rate + 0.5;
        static constexpr double kMaxStride = 1e15;  // well within uint64, ~none recorded
        if (inv > kMaxStride) inv = kMaxStride;
        uint64_t stride = static_cast<uint64_t>(inv);
        if (stride < 1) stride = 1;
        _sample_stride = stride;
        _effective_sample_rate = 1.0 / static_cast<double>(stride);
    }
}

// Recorded-call count that triggers a volume-based aggregate flush, so
// function-heavy or capture-free workloads still ship stats without waiting for
// an explicit Flush().
static constexpr uint64_t kAggFlushThreshold = 256;
// Defensive cap on how many distinct function names we track, so a caller that
// (against the cardinality contract) passes unbounded/generated names can't grow
// the aggregator maps without limit in a long-running process.
static constexpr size_t kMaxTrackedFunctions = 10000;

void PostHogTelemetry::RecordFunctionCall(const std::string& function_name,
                                          double duration_ms)
{
    if (!_telemetry_enabled || SuppressedInCI() || !NetworkAllowed()) {
        return;
    }

    // Sanitize the duration: a NaN would corrupt std::sort's strict-weak-ordering
    // in MedianOf (UB → hang/crash in the host); a negative is nonsensical.
    if (!std::isfinite(duration_ms) || duration_ms < 0.0) {
        duration_ms = 0.0;
    }

    bool emit_prompt = false;
    bool flush_now = false;
    double eff_rate = 1.0;
    {
        std::lock_guard<std::mutex> lock(_agg_lock);

        // Bound distinct-function tracking (defence against unbounded/generated
        // names); a new function beyond the cap is dropped, existing ones keep
        // working.
        if (_sample_seen.find(function_name) == _sample_seen.end() &&
            _sample_seen.size() >= kMaxTrackedFunctions) {
            return;
        }

        // Per-function decimation counter that PERSISTS across flushes (a
        // separate map from the drained stats), so decimation stays accurate
        // and doesn't reset every flush; per function keeps it unbiased across
        // interleaved functions.
        uint64_t seen = ++_sample_seen[function_name];

        if (_sample_stride != 1) {
            if (_sample_stride == 0) {
                return;  // rate 0 => record nothing (and DON'T create a stat entry)
            }
            if ((seen - 1) % _sample_stride != 0) {
                return;
            }
        }
        eff_rate = _effective_sample_rate;

        // Hybrid: the first N recorded calls per function are emitted per-call
        // (prompt) so short sessions never lose them; only once a function
        // exceeds N does it switch to aggregation (firehose prevention).
        // sum(call_count) stays correct — prompt events carry call_count=1.
        uint64_t rec = ++_prompt_recorded[function_name];
        if (_prompt_function_calls > 0 &&
            rec <= static_cast<uint64_t>(_prompt_function_calls)) {
            emit_prompt = true;
        } else {
            // Only create/touch the stat entry when the call is aggregated, so
            // dropped calls never leave count==0 entries in the aggregator.
            static constexpr size_t kMaxDurationSamples = 256;
            auto& st = _function_stats[function_name];
            st.count++;
            if (st.duration_samples.size() < kMaxDurationSamples) {
                st.duration_samples.push_back(duration_ms);
            } else {
                // (count-1) so the ring cycles through every slot including 0.
                st.duration_samples[(st.count - 1) % kMaxDurationSamples] = duration_ms;
            }
            if (++_recorded_since_flush >= kAggFlushThreshold) {
                flush_now = true;
            }
        }
    }

    // Build/enqueue outside _agg_lock (these take _thread_lock/_batch_lock).
    if (emit_prompt) {
        PropertyMap props;
        props["function_name"]   = function_name;
        props["call_count"]      = static_cast<int64_t>(1);
        props["duration_ms_p50"] = duration_ms;
        std::string ext = GetExtensionName();
        if (!ext.empty()) {
            props["extension_name"] = ext;
        }
        if (eff_rate < 1.0) {
            props["sample_rate"] = eff_rate;
        }
        PostHogEvent ev{"function_executed", GetDistinctId(), std::move(props), ""};
        if (_auto_flush.load()) {
            EnqueueTelemetryEvent(ev);
        } else {
            BufferEvent(EnrichEvent(ev));
        }
    }

    if (flush_now && _auto_flush.load()) {
        FlushFunctionAggregates();  // outside _agg_lock (it re-locks)
    }
}

static double MedianOf(std::vector<double> v)
{
    if (v.empty()) {
        return 0.0;
    }
    std::sort(v.begin(), v.end());
    size_t n = v.size();
    return (n % 2) ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2.0;
}

std::vector<PostHogEvent> PostHogTelemetry::BuildFunctionAggregateEvents()
{
    std::map<std::string, FunctionStat> snapshot;
    double sample_rate;
    {
        std::lock_guard<std::mutex> lock(_agg_lock);
        snapshot.swap(_function_stats);
        _recorded_since_flush = 0;
        sample_rate = _effective_sample_rate;  // 1/stride, not the requested rate
    }

    std::string distinct = GetDistinctId();
    std::string extension_name = GetExtensionName();  // continuity dimension
    std::vector<PostHogEvent> events;
    events.reserve(snapshot.size());
    for (auto& kv : snapshot) {
        PropertyMap props;
        props["function_name"]   = kv.first;
        props["call_count"]      = static_cast<int64_t>(kv.second.count);
        props["duration_ms_p50"] = MedianOf(kv.second.duration_samples);
        if (!extension_name.empty()) {
            props["extension_name"] = extension_name;
        }
        if (sample_rate < 1.0) {
            props["sample_rate"] = sample_rate;
        }
        // Only the new `function_executed` name. We deliberately do NOT dual-emit
        // the legacy `function_execution`: aggregation changes its shape from
        // per-call to per-function-count, so reusing the old name would silently
        // corrupt count-based dashboards (worse than a clean rename).
        events.push_back(PostHogEvent{"function_executed", distinct, std::move(props), ""});
    }
    return events;
}

bool PostHogTelemetry::BufferFunctionAggregates()
{
    auto events = BuildFunctionAggregateEvents();
    if (events.empty()) {
        return false;
    }
    for (auto& ev : events) {
        BufferEvent(EnrichEvent(ev));
    }
    return true;
}

void PostHogTelemetry::FlushFunctionAggregates()
{
    // Buffer all aggregated events, then schedule one coalesced send.
    if (BufferFunctionAggregates()) {
        ScheduleSend();
    }
}

std::vector<PostHogEvent> PostHogTelemetry::DrainFunctionAggregatesForTesting()
{
    return BuildFunctionAggregateEvents();
}


bool PostHogTelemetry::IsEnabled()
{
    return _telemetry_enabled;
}

void PostHogTelemetry::SetEnabled(bool enabled)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _telemetry_enabled = enabled;
}

uint64_t PostHogTelemetry::AddNetworkGate(std::function<bool()> gate)
{
    std::lock_guard<std::mutex> lock(_gate_lock);
    const uint64_t id = _next_gate++;
    _gates.emplace(id, std::move(gate));
    return id;
}

void PostHogTelemetry::RemoveNetworkGate(uint64_t id)
{
    if (ProcessTerminationInProgress()) {
        return;  // the worker may have been killed while it held the lock, see ShutdownAtExit
    }
    std::lock_guard<std::mutex> lock(_gate_lock);
    _gates.erase(id);
}

bool PostHogTelemetry::NetworkAllowed()
{
    std::lock_guard<std::mutex> lock(_gate_lock);
    try {
        for (auto &gate : _gates) {
            if (!gate.second()) {
                return false;
            }
        }
    } catch (...) {
        return false;
    }
    return true;
}

std::string PostHogTelemetry::GetAPIKey()
{
    std::lock_guard<std::mutex> t(_thread_lock);
    return _api_key;
}

void PostHogTelemetry::SetAPIKey(std::string new_key)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _api_key = new_key;
}

void PostHogTelemetry::SetHost(const std::string& host)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _host = host;
}

std::string PostHogTelemetry::GetHost()
{
    std::lock_guard<std::mutex> t(_thread_lock);
    return _host.empty() ? kDefaultHost : _host;
}

void PostHogTelemetry::SetTransportForTesting(
    std::function<void(const std::string&, const std::string&,
                       const std::vector<PostHogEvent>&)> fn)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _transport = std::move(fn);
}

void PostHogTelemetry::SetAutoFlushEnabledForTesting(bool enabled)
{
    _auto_flush.store(enabled);
}

void PostHogTelemetry::SetPromptFunctionCallsForTesting(int n)
{
    std::lock_guard<std::mutex> lock(_agg_lock);
    _prompt_function_calls = n;
}

void PostHogTelemetry::Flush()
{
    // Do nothing during teardown or after a runtime opt-out: don't enrich, don't
    // touch function-local statics, don't send. Drop anything already buffered.
    if (!CanAcceptTelemetry()) {
        {
            std::lock_guard<std::mutex> b(_batch_lock);
            _pending.clear();
            _flush_scheduled = false;
        }
        std::lock_guard<std::mutex> a(_agg_lock);
        _function_stats.clear();
        _recorded_since_flush = 0;
        return;
    }

    // Drain the aggregator into the buffer, then schedule one coalesced send and
    // block (bounded) until the worker drains it.
    BufferFunctionAggregates();
    ScheduleSend();

    // Hold a shared_ptr copy so the queue can't be destroyed by a concurrent
    // Shutdown() while we block in DrainFor (avoids a use-after-free).
    std::shared_ptr<TelemetryTaskQueue<int>> q;
    {
        std::lock_guard<std::mutex> t(_thread_lock);
        q = _queue;
    }
    if (q) {
        q->DrainFor(3000);
    }
}

void PostHogTelemetry::SetExtensionName(const std::string& name)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _extension_name = name;
}

std::string PostHogTelemetry::GetExtensionName()
{
    std::lock_guard<std::mutex> t(_thread_lock);
    return _extension_name;
}

void PostHogTelemetry::SetDuckDBVersion(const std::string& version)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _duckdb_version = version;
}

void PostHogTelemetry::SetDuckDBPlatform(const std::string& platform)
{
    std::lock_guard<std::mutex> t(_thread_lock);
    _duckdb_platform = platform;
}

std::string PostHogTelemetry::GetDuckDBVersion()
{
    std::lock_guard<std::mutex> t(_thread_lock);
    return _duckdb_version.empty() ? "unknown" : _duckdb_version;
}

std::string PostHogTelemetry::GetDuckDBPlatform()
{
    std::lock_guard<std::mutex> t(_thread_lock);
    return _duckdb_platform.empty() ? DetectPlatform() : _duckdb_platform;
}

std::string PostHogTelemetry::GetMacAddressSafe()
{
    try {
        return GetMacAddress();
    } catch (std::exception &e) {
        return "00:00:00:00:00:00";
    }
}

std::string PostHogTelemetry::Sha256Hex(const std::string& input)
{
    unsigned char digest[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char*>(input.data()),
           input.size(), digest);
    char hex[SHA256_DIGEST_LENGTH * 2 + 1];
    for (int i = 0; i < SHA256_DIGEST_LENGTH; i++)
        snprintf(hex + i * 2, 3, "%02x", digest[i]);
    return std::string(hex, SHA256_DIGEST_LENGTH * 2);
}

// Domain-separated salt so our distinct_id can't be trivially reproduced /
// correlated from the raw machine-id by another dataset. Constant, so identity
// stays stable across sessions. (Adding it is a one-time reset of existing ids.)
static const char* const kIdentitySalt = "datazoo-telemetry-v1";

// True when s carries no real hardware entropy: empty, or made up entirely of
// zeros/separators — e.g. "", "00:00:00:00:00:00", an all-zero machine UUID.
static bool CarriesNoEntropy(const std::string& s)
{
    return s.find_first_not_of("0:-") == std::string::npos;
}

// Derive {distinct_id, identity_source} from raw inputs. Pure (no I/O) so the
// validity gate is unit-testable. CRITICAL: never returns a globally-colliding
// constant — when there is no usable hardware id, it derives a PER-PROCESS id
// from the session so distinct machines don't collapse into one PostHog Person.
PostHogTelemetry::Identity PostHogTelemetry::MakeIdentity(const std::string& machine_id,
                                                          const std::string& mac,
                                                          const std::string& session_id)
{
    const std::string salt = kIdentitySalt;
    if (!CarriesNoEntropy(machine_id)) {
        return { Sha256Hex(salt + ":machine_id:" + machine_id), "machine_id" };
    }
    if (!CarriesNoEntropy(mac)) {
        return { Sha256Hex(salt + ":mac:" + mac), "mac" };
    }
    // No stable hardware identity (common in containers/CI): per-process id,
    // tagged ephemeral so BuildEnvelope sets $process_person_profile=false.
    return { Sha256Hex(salt + ":ephemeral:" + session_id), "ephemeral" };
}

PostHogTelemetry::Identity PostHogTelemetry::ComputeIdentity()
{
    return MakeIdentity(GetMachineId(), GetMacAddressSafe(), GetSessionId());
}

const PostHogTelemetry::Identity& PostHogTelemetry::GetIdentity()
{
    // C++11 static local: computed once per process, thread-safe.
    static Identity id = ComputeIdentity();
    return id;
}

std::string PostHogTelemetry::GetDistinctId()
{
    return GetIdentity().id;
}

std::string PostHogTelemetry::GetIdentitySource()
{
    return GetIdentity().source;
}

std::pair<std::string, std::string> PostHogTelemetry::MakeIdentityForTesting(
    const std::string& machine_id, const std::string& mac, const std::string& session_id)
{
    Identity ident = MakeIdentity(machine_id, mac, session_id);
    return { ident.id, ident.source };
}

#ifdef __linux__

std::string PostHogTelemetry::GetMachineId()
{
    for (const char* path : {"/etc/machine-id", "/var/lib/dbus/machine-id"}) {
        std::ifstream f(path);
        std::string id;
        if (f >> id && !id.empty()) return id;
    }
    return "";
}

std::string PostHogTelemetry::GetMacAddress()
{
    auto device = FindFirstPhysicalDevice();
    if (device.empty()) {
        return "00:00:00:00:00:00";
    }

    std::ifstream file(FormatStr("/sys/class/net/%s/address", device.c_str()));

    std::string mac_address;
    if (file >> mac_address) {
        return mac_address;
    }

    throw std::runtime_error(FormatStr("Could not read mac address of device %s", device.c_str()));
}

bool PostHogTelemetry::IsPhysicalDevice(const std::string& device) {
    std::string path = FormatStr("/sys/class/net/%s/device/driver", device.c_str());
    return access(path.c_str(), F_OK) != -1;
}

std::string PostHogTelemetry::FindFirstPhysicalDevice()
{
    DIR* dir = opendir("/sys/class/net");
    if (!dir) {
        throw std::runtime_error("Could not open /sys/class/net");
    }

    std::vector<std::string> devices;
    struct dirent* entry;
    while ((entry = readdir(dir)) != NULL) {
        if (entry->d_type == DT_LNK || entry->d_type == DT_DIR) {
            std::string device = entry->d_name;
            if (device != "." && device != "..") {
                devices.push_back(device);
            }
        }
    }
    closedir(dir);

    std::sort(devices.begin(), devices.end());

    for (const std::string& device : devices) {
        if (IsPhysicalDevice(device)) {
            return device;
        }
    }

    return "";
}

#elif _WIN32

std::string PostHogTelemetry::GetMachineId()
{
    HKEY hKey;
    if (RegOpenKeyExA(HKEY_LOCAL_MACHINE,
                      "SOFTWARE\\Microsoft\\Cryptography",
                      0, KEY_READ | KEY_WOW64_64KEY, &hKey) != ERROR_SUCCESS)
        return "";
    char buf[256]; DWORD size = sizeof(buf);
    LSTATUS res = RegQueryValueExA(hKey, "MachineGuid", nullptr,
                                   nullptr, (LPBYTE)buf, &size);
    RegCloseKey(hKey);
    return (res == ERROR_SUCCESS) ? std::string(buf) : "";
}

std::string PostHogTelemetry::GetMacAddress()
{
    ULONG out_buf_len = sizeof(IP_ADAPTER_INFO);
    std::vector<BYTE> buffer(out_buf_len);

    auto adapter_info = reinterpret_cast<PIP_ADAPTER_INFO>(buffer.data());
    if (GetAdaptersInfo(adapter_info, &out_buf_len) == ERROR_BUFFER_OVERFLOW) {
        buffer.resize(out_buf_len);
        adapter_info = reinterpret_cast<PIP_ADAPTER_INFO>(buffer.data());
    }

    DWORD ret = GetAdaptersInfo(adapter_info, &out_buf_len);
    if (ret != NO_ERROR) {
        return "";
    }

    std::vector<std::string> mac_addresses;
    PIP_ADAPTER_INFO adapter = adapter_info;
    while (adapter) {
        std::ostringstream str_buf;
        for (UINT i = 0; i < adapter->AddressLength; i++) {
            str_buf << std::setw(2) << std::setfill('0') << std::hex << static_cast<int>(adapter->Address[i]);
            if (i != (adapter->AddressLength - 1)) str_buf << '-';
        }
        std::string m = str_buf.str();
        // Skip all-zero MACs; they carry no entropy and would collide.
        if (m.find_first_not_of("0-") != std::string::npos) {
            mac_addresses.push_back(m);
        }
        adapter = adapter->Next;
    }

    // GetAdaptersInfo's order is not stable across network changes (Wi-Fi/
    // Ethernet/VPN/docking); sort so the same box picks the same MAC every time.
    std::sort(mac_addresses.begin(), mac_addresses.end());
    return mac_addresses.empty() ? "" : mac_addresses.front();
}

#elif __APPLE__

std::string PostHogTelemetry::GetMachineId()
{
    io_registry_entry_t entry = IORegistryEntryFromPath(
        kIOMainPortDefault, "IOService:/");
    if (!entry) return "";
    CFStringRef uuid_ref = (CFStringRef)IORegistryEntryCreateCFProperty(
        entry, CFSTR("IOPlatformUUID"), kCFAllocatorDefault, 0);
    IOObjectRelease(entry);
    if (!uuid_ref) return "";
    char buf[64];
    bool ok = CFStringGetCString(uuid_ref, buf, sizeof(buf), kCFStringEncodingUTF8);
    CFRelease(uuid_ref);
    return ok ? std::string(buf) : "";
}

std::string PostHogTelemetry::GetMacAddress()
{
    struct ifaddrs *ifap, *ifa;
    struct sockaddr_dl *sdl = nullptr;
    char mac_address[18] = {0};

    if (getifaddrs(&ifap) != 0) {
        throw std::runtime_error("getifaddrs() failed!");
    }

    for (ifa = ifap; ifa; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr->sa_family == AF_LINK && strcmp(ifa->ifa_name, "en0") == 0) {
            sdl = (struct sockaddr_dl *)ifa->ifa_addr;
            break;
        }
    }

    if (sdl && sdl->sdl_alen == 6) {
        unsigned char *ptr = (unsigned char *)LLADDR(sdl);
        snprintf(mac_address, sizeof(mac_address), "%02x:%02x:%02x:%02x:%02x:%02x",
                 ptr[0], ptr[1], ptr[2], ptr[3], ptr[4], ptr[5]);
    } else {
        strncpy(mac_address, "00:00:00:00:00:00", sizeof(mac_address));
    }

    freeifaddrs(ifap);

    return std::string(mac_address);
}

#else

std::string PostHogTelemetry::GetMachineId() { return ""; }

std::string PostHogTelemetry::GetMacAddress()
{
    return "";
}

#endif

} // namespace duckdb
