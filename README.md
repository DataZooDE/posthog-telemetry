# DuckDB PostHog Telemetry Library

A reusable C++ library for integrating PostHog telemetry into DuckDB extensions. This library allows extensions to send anonymous usage data (extension load, function execution) to a configured PostHog instance.

## Features

- Asynchronous event queue (non-blocking) with real batch coalescing.
- Thread-safe singleton access.
- **Analysis-first schema (`telemetry_schema: 2`)**: a common envelope
  (`product`, `os`/`arch`, `is_ci`, `is_container`, `$session_id`, `$groups`, …)
  on every event; generalised `Capture`/`CaptureFeature`/`CaptureError`;
  aggregated `function_executed` (no per-call firehose); group analytics.
- Typed properties (`PropertyValue`): numbers and bools serialise as real JSON
  types for HogQL aggregation.
- Stable, pseudonymous per-machine `distinct_id` (salted SHA-256 of the OS
  machine id, MAC fallback). Survives reboots/reinstalls/network changes; falls
  back to a per-process `ephemeral` id (never a colliding constant) when no
  stable hardware id exists, tagged `identity_source` + `$process_person_profile`.
- **Enabled by default**, with user opt-out via DuckDB settings or environment
  variable, enforced at the transport (nothing leaves the machine when disabled).
- **Silent in CI**: when a CI environment is detected nothing is captured, queued
  or sent, unless the project opts in with `DATAZOO_TELEMETRY_IN_CI=1`.
- **Never in the way of its host**: a server that hangs up cannot end the process
  (no SIGPIPE), and the host's signal handling stays as it is.
- **Obeys `enable_external_access = false`** in extensions that call
  `FollowExternalAccess()`.
- Buffered events auto-send on a background interval (and at a size threshold);
  `Flush()` forces a synchronous drain for short-lived processes; the at-exit
  *discard* stays the safety net.
- Designed to be included as a git submodule; cross-language schema in
  [`TELEMETRY-SCHEMA.md`](TELEMETRY-SCHEMA.md); PostHog **project** setup in
  [`POSTHOG-SETUP.md`](POSTHOG-SETUP.md).

## Dependencies

This library depends on the DuckDB extension environment, specifically:
- `duckdb` (headers)
- `duckdb_httplib_openssl` (HTTP client with SSL)

These are typically available in the DuckDB extension build system.

## Project Structure

```
.
├── include
│   └── telemetry.hpp    # Public header
├── src
│   └── telemetry.cpp    # Implementation
├── CMakeLists.txt       # Build configuration
├── LICENSE              # MIT License
├── AI_INTEGRATION_GUIDE.md  # Step-by-step integration guide
└── README.md            # This file
```

## Usage

1.  **Add as Submodule**:
    ```bash
    git submodule add git@github.com:DataZooDE/posthog-telemetry.git posthog-telemetry
    git submodule update --init --recursive
    ```

2.  **Configure Build**:
    Add `add_subdirectory(posthog-telemetry)` and link `posthog_telemetry` to your extension target.

    ```cmake
    add_subdirectory(posthog-telemetry)
    target_link_libraries(your_extension PRIVATE posthog_telemetry)
    ```

3.  **Code Integration**:
    Initialize and use the telemetry in your extension entry point.

    ```cpp
    #include "telemetry.hpp"

    // In your extension load function
    auto& telemetry = duckdb::PostHogTelemetry::Instance();
    telemetry.SetAPIKey("YOUR_POSTHOG_API_KEY");
    telemetry.CaptureExtensionLoad("your_extension_name", "1.0.0");
    ```

## API Reference

Full event schema (envelope, event catalogue, per-product `feature` enums,
cardinality rule, opt-out contract) lives in
[`TELEMETRY-SCHEMA.md`](TELEMETRY-SCHEMA.md) — the single source of truth every
product vendors.

### PostHogTelemetry

```cpp
// Get singleton instance
static PostHogTelemetry& Instance();

// --- configuration ---
void SetProduct(const std::string& name, const std::string& version,
                const std::string& edition = "oss");   // envelope identity
void SetAPIKey(std::string new_key);                    // default: shared key
void SetHost(const std::string& host);                  // default eu.i.posthog.com
void SetSampling(double rate);                          // 0..1 for hot events
void SetEnabled(bool enabled);
bool IsEnabled();

// --- capture ---
void Capture(const std::string& event, PropertyMap props = {});      // general
void CaptureFeature(const std::string& feature, PropertyMap props = {});
void CaptureError(const std::string& error_class, PropertyMap props = {}); // -> $exception
void RecordFunctionCall(const std::string& fn, double duration_ms = 0);    // aggregated
void CaptureExtensionLoad(const std::string& extension_name,
                          const std::string& extension_version = "0.1.0");

// --- grouping (account-level analytics) ---
void AssociateGroup(const std::string& type, const std::string& key,
                    PropertyMap props = {});

// --- lifecycle ---
void Flush();          // synchronously drain buffered events before exit (bounded)
static void Cleanup(); // stop+join the worker before unloading a module (dlclose)
```

`PropertyMap` is `std::map<std::string, PropertyValue>`; `PropertyValue`
accepts `string`/`int`/`double`/`bool` and serialises numbers and bools as real
JSON types (so `is_ci`, `call_count`, `duration_ms` aggregate in HogQL).

### Migration to schema 2 (`2.0.0`)

The API is **additive** — existing embedders upgrade the library version
**without editing any call site**. `CaptureExtensionLoad` keeps working and
dual-emits the legacy `extension_load` name (same shape) for one release.
`CaptureFunctionExecution` keeps compiling but now feeds the aggregated
`function_executed` model (hybrid: first N calls per-call, then aggregated) — the
legacy per-call `function_execution` name is **retired**, not dual-emitted,
because aggregation changes its shape; migrate `function_execution` queries to
`function_executed` with `sum(call_count)`. To adopt the new analysis features:

1. **Call `SetProduct(name, version, edition)`** once at startup so events carry
   a stable `product` identity (otherwise it falls back to the extension name).
2. Replace per-call `CaptureFunctionExecution` with `RecordFunctionCall` to get
   aggregated `function_executed` events instead of a per-call firehose.
3. Emit `CaptureFeature(...)` / `CaptureError(...)` for your top capabilities and
   failure modes; associate an `account` group for enterprise builds.
4. Call `Flush()` before exit in short-lived processes/CLIs.

### Unloading the module (`dlclose`)

If the library is statically linked into a module that may be **unloaded before
the process exits** (e.g. a DuckDB extension that gets `dlclose`d), call
`PostHogTelemetry::Cleanup()` before unload. It stops and joins the background
worker so no thread is left executing in about-to-be-unmapped code. Because C++
cannot unregister the `atexit` handler that the library installs on first use,
also load such a module `RTLD_NODELETE` (so it stays mapped) to keep that handler
valid at process exit. Hosts that keep the module loaded for the whole process
lifetime — the common DuckDB case — need neither: the `atexit` path already tears
down safely at exit.

> **Host default:** `https://eu.i.posthog.com` — PostHog's EU *ingestion* host
> (verified: `/batch/` returns 200 directly). Use `SetHost(...)` for a
> self-hosted / US / other endpoint.

## Disabling Telemetry

Users can disable telemetry in multiple ways:

### Environment Variable

Set `DATAZOO_DISABLE_TELEMETRY` to disable all telemetry:

```bash
export DATAZOO_DISABLE_TELEMETRY=1
# or
export DATAZOO_DISABLE_TELEMETRY=true
```

`DATAZOO_DISABLE_TELEMETRY` always wins, including over the CI opt-in below.

### CI environments (off by default)

When any of `CI`, `GITHUB_ACTIONS`, `GITLAB_CI`, `BUILDKITE`, `JENKINS_URL`, `TEAMCITY_VERSION`, `TF_BUILD`, `CIRCLECI`, `LINUX_CI_IN_DOCKER` is set to a value other than empty, `0` or `false`, the
library sends **nothing**: no events are captured, queued or posted. CI runs are
not product usage, so they are dropped at the source rather than tagged and
filtered later.

To send events from CI anyway (for example to verify your own telemetry
wiring), opt in:

```bash
export DATAZOO_TELEMETRY_IN_CI=1   # or true / yes
```

Opted-in CI events behave as before: they are tagged `is_ci: true` and carry
`$process_person_profile: false`. Both variables are read once per process and
cached (no `getenv` per event), so set them before the extension loads.
`PostHogTelemetry::SuppressedInCI()` reports the current state.

### `enable_external_access`

A database with `enable_external_access = false` sends no telemetry. A DuckDB
extension opts into this with one line, before its first event:

```cpp
#include "telemetry_duckdb.hpp"

FollowExternalAccess(loader.GetDatabaseInstance());
```

The setting is read again for every event and right before each request, so a host
that loads its extensions first and locks the database afterwards is covered, too:
events still waiting are discarded. A request that is already on its way is not
interrupted. Databases in one process share the telemetry; one locked database is
enough to stop it until that database closes. Switching telemetry on does not
override this.

Programs without DuckDB have the same mechanism as `AddNetworkGate()`.

### DuckDB Setting

Extensions should register a DuckDB setting for user opt-out:

```sql
SET your_extension_telemetry_enabled = false;
```

See `AI_INTEGRATION_GUIDE.md` for implementation details.

## Event Properties

Every event carries the common **envelope** (`product`, `product_version`,
`product_edition`, `duckdb_version`, `os`, `arch`, `platform`, `is_ci`,
`is_container`, `telemetry_schema`, `$session_id`, `identity_source`, `$groups`
once a group is associated, and `$process_person_profile` for ephemeral/CI
events), plus `distinct_id` (stable pseudonymous machine/deployment hash) and an
ISO8601 `timestamp`. See [`TELEMETRY-SCHEMA.md`](TELEMETRY-SCHEMA.md) for the
identity model and provisioning caveats.

Event-specific properties and the full catalogue are documented in
[`TELEMETRY-SCHEMA.md`](TELEMETRY-SCHEMA.md). In brief:

| Event | Key properties |
|---|---|
| `extension_loaded` (+ legacy `extension_load`) | `extension_name`, `extension_version`, `extension_platform` |
| `feature_used` | `feature`, `feature_detail`, `duration_ms` |
| `function_executed` (aggregated; legacy `function_execution` retired) | `function_name`, `call_count`, `duration_ms_p50`, `extension_name`, `sample_rate?` |
| `$exception` | `error_class` (enum), `feature`, `phase`, auto `$exception_list` + `$exception_fingerprint` (Error Tracking issue creation/grouping) |
| `$groupidentify` | `$group_type`, `$group_key`, `$group_set` |

## License

MIT License. See [LICENSE](LICENSE) file.
