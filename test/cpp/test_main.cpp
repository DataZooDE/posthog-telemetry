#define CATCH_CONFIG_RUNNER
#include <cstdlib>
#include <iostream>
#include <string>
#include "catch.hpp"
#include "telemetry.hpp"

#ifndef _WIN32
int RunHangupClient(const std::string &mode, const std::string &port); // test_hangup.cpp
#endif

int main(int argc, char *argv[]) {
    // Ensure tests never send data to PostHog
#ifdef _WIN32
    _putenv_s("DATAZOO_DISABLE_TELEMETRY", "1");
    // The suite itself runs in CI. Opt in so the capture/queue/batch paths are
    // exercised there (the injected transport and DATAZOO_DISABLE_TELEMETRY keep
    // anything from leaving the machine); the CI-suppression test clears this.
    _putenv_s("DATAZOO_TELEMETRY_IN_CI", "1");
#else
    setenv("DATAZOO_DISABLE_TELEMETRY", "1", 1);
    setenv("DATAZOO_TELEMETRY_IN_CI", "1", 1);
#endif
    duckdb::PostHogTelemetry::ResetDetectionCacheForTesting();

#ifndef _WIN32
    if (argc == 4 && std::string(argv[1]) == "--hangup-client") {
        // Sends to a server of the test on this machine only.
        unsetenv("DATAZOO_DISABLE_TELEMETRY");
        duckdb::PostHogTelemetry::Instance().SetAutoFlushEnabledForTesting(false);
        return RunHangupClient(argv[2], argv[3]);
    }
#endif

    // Disable automatic per-event/threshold flushing so batching and
    // aggregation are driven deterministically by explicit Flush()/Drain in the
    // tests. The dedicated auto-flush test re-enables it locally.
    duckdb::PostHogTelemetry::Instance().SetAutoFlushEnabledForTesting(false);
    // Make all function calls aggregate (no per-call prompt phase) so aggregation
    // tests can assert exact counts. The dedicated prompt test overrides this.
    duckdb::PostHogTelemetry::Instance().SetPromptFunctionCallsForTesting(0);

    std::cout << std::endl << "**** PostHog Telemetry Unit Tests ****" << std::endl << std::endl;

    return Catch::Session().run(argc, argv);
}
