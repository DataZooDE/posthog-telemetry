#pragma once

// For DuckDB extensions: telemetry obeys the database's `enable_external_access`.
//
// Kept apart from telemetry.hpp, which programs without DuckDB use as well. Works with DuckDB 1.4, 1.5 and 2.0.

#include "duckdb/main/database.hpp"
#include "telemetry.hpp"

#if !defined(POSTHOG_TELEMETRY_DISABLED)
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/storage/object_cache.hpp"
#endif

namespace duckdb {

#if !defined(POSTHOG_TELEMETRY_DISABLED)

// Closes telemetry's network gate while the database has external access switched off, and removes the gate when the database
// closes. It lives in the database's object cache: that is destroyed while the settings still exist, and removing a gate waits
// for a running question, so the setting of a closed database is never read. (A weak pointer to the database would not do: the
// telemetry worker could then become its last owner and would have to close it.)
class TelemetryExternalAccessGate : public ObjectCacheEntry {
public:
    explicit TelemetryExternalAccessGate(DatabaseInstance &db)
        : _id(PostHogTelemetry::Instance().AddNetworkGate([&db] { return Allowed<EnableExternalAccessSetting>(db.config, 0); })) {
    }
    ~TelemetryExternalAccessGate() override {
        PostHogTelemetry::Instance().RemoveNetworkGate(_id);
    }

    static string ObjectType() {
        return "posthog_telemetry_gate";
    }
    string GetObjectType() override {
        return ObjectType();
    }
    // DuckDB 1.5 and later: never evicted. (No `override`: 1.4 does not have it.)
    virtual optional_idx GetEstimatedCacheMemory() const {
        return optional_idx();
    }

private:
    // DuckDB 1.4 keeps this setting in a field; 1.5 and later have no such field. There it is read by its index: a lookup by
    // name costs microseconds and takes a lock that all threads share, and this is asked for every recorded function call.
    template <class SETTING, class CONFIG>
    static auto Allowed(const CONFIG &config, int) -> decltype(static_cast<bool>(config.options.enable_external_access)) {
        return config.options.enable_external_access;
    }
    template <class SETTING, class CONFIG>
    static bool Allowed(const CONFIG &config, long) {
        Value allowed;
        if (!config.TryGetCurrentUserSetting(SETTING::SettingIndex, allowed)) {
            return string(SETTING::DefaultValue) == "true"; // never set
        }
        return !allowed.IsNull() && BooleanValue::Get(allowed);
    }

    const uint64_t _id;
};

// Call this in the extension's load function BEFORE the first telemetry event. Calling it again is harmless.
//
// Several databases in one process share one telemetry instance, whose events do not say which database they come from:
// nothing is sent while any of them forbids external access.
inline void FollowExternalAccess(DatabaseInstance &db) {
    // Every extension has its own copy of the library and so its own gate: the instance's address tells them apart.
    const auto key = TelemetryExternalAccessGate::ObjectType() + "_" +
                     std::to_string(reinterpret_cast<uintptr_t>(&PostHogTelemetry::Instance()));
    db.GetObjectCache().GetOrCreate<TelemetryExternalAccessGate>(key, db);
}

#else

inline void FollowExternalAccess(DatabaseInstance &) {}

#endif

} // namespace duckdb
