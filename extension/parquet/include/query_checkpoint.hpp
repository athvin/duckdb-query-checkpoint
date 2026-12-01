#pragma once

#include "duckdb.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"

#include <csignal>
#include <sqlite3.h>

namespace duckdb {
namespace query_checkpoint {

struct Aggregate {
	int64_t count = 0;
	hugeint_t sum = 0;
	bool has_sum = false;
};

// A false first component is SQL NULL and always has zero as the second component.
using GroupKey = std::pair<bool, int64_t>;
using GroupRow = std::pair<GroupKey, Aggregate>;
using Groups = vector<GroupRow>;

inline bool KeyLess(const GroupRow &lhs, const GroupRow &rhs) {
	return lhs.first < rhs.first;
}

extern volatile std::sig_atomic_t terminate_requested;
void Boundary(const char *name, idx_t group, sqlite3 *uncommitted = nullptr);
string HashFile(const string &path);
string CopyAndHash(const string &source, const string &target, idx_t expected_size);
void Trace(const char *name, idx_t number);

// One instance per worker attempt. The kernel releases its lock on process death.
class Store {
public:
	Store(const string &directory, const string &binary);
	~Store();
	Store(const Store &) = delete;
	Store &operator=(const Store &) = delete;

	void BindLayout(const string &layout);
	void Restore(Groups &groups, idx_t total);
	void WatchRequests();
	bool Requested();
	void Publish(const Groups &groups, idx_t next_group);
	void RecordOutputCompletion();
	string directory, path, query, identity;
	string lake_catalog, lake_schema, lake_table, lake_uuid, lake_revision;
	idx_t lake_version = 0;
	idx_t next = 0, generation = 0, cadence = 0;
	idx_t output_cursor = 0;
	bool complete = false, paused = false, stalled = false;

private:
	bool CheckRequestQueue();
	bool RefreshNotification();
	idx_t SampleControl(bool &pause);
	void Acknowledge(idx_t through, idx_t gen);
	sqlite3 *control = nullptr;
	idx_t acknowledged = 0;
	sqlite3 *db = nullptr;
	string layout_checksum;
	bool has_output_table = false;
	int lock_fd = -1;
	int notify_fd = -1;
	uint8_t *notification = nullptr;
	void Close();
};

void Register(DBConfig &config);
unique_ptr<QueryResult> Execute(Connection &connection, Store &store);
void PauseOutput(QueryResult &result, Store &store);

} // namespace query_checkpoint
} // namespace duckdb
