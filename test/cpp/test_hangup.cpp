// A server that hangs up in the middle of a request must not end the host process.
//
// OpenSSL writes to its socket with write(), so a write to a connection the peer has closed raises SIGPIPE, whose default
// action is to terminate the process: here that would be the user's DuckDB shell, Python session or server. The client
// therefore runs in a process of its own (this binary, started again by RunHangupClient's argument), and the test looks at how
// that process ended.
#ifndef _WIN32

#include "catch.hpp"
#include "telemetry.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <netinet/in.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <poll.h>
#include <spawn.h>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef __APPLE__
#include <crt_externs.h>
#include <mach-o/dyld.h>
#define environ (*_NSGetEnviron())
#else
extern char **environ;
#endif

using namespace duckdb;

namespace {

constexpr int kRequests = 10;

// Completes the TLS handshake of every connection and closes it without reading the request.
class HangupServer {
public:
    HangupServer() {
        MakeCertificate();
        ctx = SSL_CTX_new(TLS_server_method());
        REQUIRE(SSL_CTX_use_certificate(ctx, cert) == 1);
        REQUIRE(SSL_CTX_use_PrivateKey(ctx, key) == 1);

        listener = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        REQUIRE(bind(listener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0);
        REQUIRE(listen(listener, 16) == 0);
        socklen_t len = sizeof(addr);
        REQUIRE(getsockname(listener, reinterpret_cast<sockaddr *>(&addr), &len) == 0);
        port = ntohs(addr.sin_port);

        char path[] = "/tmp/posthog-telemetry-ca-XXXXXX";
        int fd = mkstemp(path);
        REQUIRE(fd >= 0);
        ca_file = path;
        FILE *f = fdopen(fd, "w");
        PEM_write_X509(f, cert);
        fclose(f);

        worker = std::thread([this] { Serve(); });
    }
    ~HangupServer() {
        stop = true;
        worker.join();
        close(listener);
        unlink(ca_file.c_str());
        SSL_CTX_free(ctx);
        X509_free(cert);
        EVP_PKEY_free(key);
    }

    int port = 0;
    std::string ca_file;
    std::atomic<int> handshakes {0};

private:
    void Serve() {
        sigset_t pipe;
        sigemptyset(&pipe);
        sigaddset(&pipe, SIGPIPE);
        pthread_sigmask(SIG_BLOCK, &pipe, nullptr);
        while (!stop) {
            pollfd p {listener, POLLIN, 0};
            if (poll(&p, 1, 50) <= 0) {
                continue;
            }
            int fd = accept(listener, nullptr, nullptr);
            if (fd < 0) {
                continue;
            }
#ifdef __APPLE__
            int on = 1;
            setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on));
#endif
            SSL *ssl = SSL_new(ctx);
            SSL_set_fd(ssl, fd);
            if (SSL_accept(ssl) == 1) {
                handshakes++;
            }
            SSL_free(ssl);
            close(fd);
        }
    }

    // Self-signed, for "localhost"; the client trusts it through SSL_CERT_FILE.
    void MakeCertificate() {
        EVP_PKEY_CTX *kctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr);
        REQUIRE(EVP_PKEY_keygen_init(kctx) == 1);
        REQUIRE(EVP_PKEY_CTX_set_rsa_keygen_bits(kctx, 2048) == 1);
        REQUIRE(EVP_PKEY_keygen(kctx, &key) == 1);
        EVP_PKEY_CTX_free(kctx);
        cert = X509_new();
        X509_set_version(cert, 2);
        ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
        X509_gmtime_adj(X509_getm_notBefore(cert), -3600);
        X509_gmtime_adj(X509_getm_notAfter(cert), 3600);
        X509_set_pubkey(cert, key);
        X509_NAME *name = X509_NAME_new();
        X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char *>("localhost"), -1, -1, 0);
        X509_set_subject_name(cert, name);
        X509_set_issuer_name(cert, name);
        X509_NAME_free(name);
        for (auto &ext : {std::make_pair(NID_subject_alt_name, "DNS:localhost"),
                          std::make_pair(NID_basic_constraints, "critical,CA:TRUE")}) {
            X509_EXTENSION *e = X509V3_EXT_conf_nid(nullptr, nullptr, ext.first, ext.second);
            X509_add_ext(cert, e, -1);
            X509_EXTENSION_free(e);
        }
        REQUIRE(X509_sign(cert, key, EVP_sha256()) > 0);
    }

    EVP_PKEY *key = nullptr;
    X509 *cert = nullptr;
    SSL_CTX *ctx = nullptr;
    int listener = -1;
    std::atomic<bool> stop {false};
    std::thread worker;
};

std::string OwnPath() {
#ifdef __APPLE__
    char buf[4096];
    uint32_t size = sizeof(buf);
    return _NSGetExecutablePath(buf, &size) == 0 ? std::string(buf) : std::string();
#else
    char buf[4096];
    ssize_t n = readlink("/proc/self/exe", buf, sizeof(buf));
    return n > 0 ? std::string(buf, static_cast<size_t>(n)) : std::string();
#endif
}

// Runs this binary as the client and returns its wait status.
int RunClient(const HangupServer &server, const char *mode) {
    const std::string self = OwnPath(), port = std::to_string(server.port);
    std::vector<std::string> env_strings;
    for (char **e = environ; *e; ++e) {
        const std::string s(*e);
        if (s.rfind("DATAZOO_DISABLE_TELEMETRY=", 0) != 0 && s.rfind("SSL_CERT_FILE=", 0) != 0) {
            env_strings.push_back(s);
        }
    }
    env_strings.push_back("SSL_CERT_FILE=" + server.ca_file);
    std::vector<char *> env;
    for (auto &s : env_strings) {
        env.push_back(&s[0]);
    }
    env.push_back(nullptr);
    const char *argv[] = {self.c_str(), "--hangup-client", mode, port.c_str(), nullptr};
    pid_t pid = 0;
    REQUIRE(posix_spawn(&pid, self.c_str(), nullptr, nullptr, const_cast<char **>(argv), env.data()) == 0);
    int status = 0;
    REQUIRE(waitpid(pid, &status, 0) == pid);
    return status;
}

void RequireSurvived(int status, const HangupServer &server) {
    INFO("signal " << (WIFSIGNALED(status) ? WTERMSIG(status) : 0) << " (SIGPIPE is " << SIGPIPE << "), exit code "
                   << (WIFEXITED(status) ? WEXITSTATUS(status) : -1) << ", handshakes " << server.handshakes.load());
    REQUIRE(WIFEXITED(status));
    REQUIRE(WEXITSTATUS(status) == 0);
    // Without completed handshakes there was no write to a closed connection, and the test would prove nothing.
    REQUIRE(server.handshakes.load() >= kRequests);
}

} // namespace

// The client process: called by main() for "--hangup-client <mode> <port>". 0 = survived.
int RunHangupClient(const std::string &mode, const std::string &port) {
    signal(SIGPIPE, SIG_DFL);
    sigset_t before, after, pending;
    sigemptyset(&before);
    pthread_sigmask(SIG_SETMASK, &before, nullptr);

    const std::string host = "https://localhost:" + port;
    // About 1 MB, so that the request takes many writes and some come after the connection is gone.
    PostHogEvent event {"hangup", "test", {}, ""};
    for (int i = 0; i < 20; i++) {
        event.properties["p" + std::to_string(i)] = std::string(512, 'x');
    }
    const std::vector<PostHogEvent> events(100, event);
    auto &telemetry = PostHogTelemetry::Instance();
    telemetry.SetHost(host);
    for (int i = 0; i < kRequests; i++) {
        if (mode == "worker") {
            for (auto &e : events) {
                telemetry.Capture(e.event_name, e.properties);
            }
            telemetry.Flush();
        } else {
            PostHogProcessBatch("phc_test", host, events);
        }
    }
    // The host's own signal handling is as it was: nothing blocked, nothing left behind.
    pthread_sigmask(SIG_SETMASK, nullptr, &after);
    sigpending(&pending);
    return sigismember(&after, SIGPIPE) || sigismember(&pending, SIGPIPE) ? 3 : 0;
}

TEST_CASE("Hangup - the background worker survives a server that closes the connection", "[hangup]") {
    HangupServer server;
    RequireSurvived(RunClient(server, "worker"), server);
}

TEST_CASE("Hangup - a direct call survives and leaves the caller's signals alone", "[hangup]") {
    HangupServer server;
    RequireSurvived(RunClient(server, "direct"), server);
}

#endif // !_WIN32
