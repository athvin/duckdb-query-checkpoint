#include "query_checkpoint.hpp"
#include "mbedtls_wrapper.hpp"

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <stdexcept>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace duckdb {
namespace query_checkpoint {
using Hash = duckdb_mbedtls::MbedTlsWrapper::SHA256State;

volatile std::sig_atomic_t terminate_requested = 0;

void Trace(const char *name, idx_t number) {
	if (std::getenv("DUCKDB_CP_TRACE")) {
		std::fprintf(stderr, "%s %llu\n", name, static_cast<unsigned long long>(number));
		std::fflush(stderr);
	}
}

void Boundary(const char *name, idx_t group, sqlite3 *uncommitted) {
	// A test process can stop this worker at an instruction boundary, then SIGCONT or SIGKILL it.
	const char *target = std::getenv("DUCKDB_CP_STOP");
	if (target && string(target) == string(name) + ":" + std::to_string(group)) {
		// Reproduce eviction after dirty SQLite pages hit disk, even on hosts with a large page cache.
		if (uncommitted && sqlite3_db_cacheflush(uncommitted) != SQLITE_OK) {
			throw std::runtime_error(sqlite3_errmsg(uncommitted));
		}
		std::fprintf(stderr, "STOP %s %llu\n", name, static_cast<unsigned long long>(group));
		std::fflush(stderr);
		std::raise(SIGSTOP);
	}
}

static string Hex(Hash &hash) {
	char result[64];
	hash.FinishHex(result);
	return string(result, sizeof(result));
}

static string Digest(const string &str) {
	Hash hash;
	hash.AddString(str);
	return Hex(hash);
}

string HashFile(const string &path) {
	std::ifstream file(path, std::ios::binary);
	if (!file) {
		throw IOException("cannot open file for checksum: %s", path);
	}
	Hash hash;
	char buffer[65536];
	while (file.read(buffer, sizeof(buffer)) || file.gcount()) {
		hash.AddBytes(reinterpret_cast<const_data_ptr_t>(buffer), file.gcount());
	}
	if (!file.eof()) {
		throw IOException("cannot read file for checksum: %s", path);
	}
	return Hex(hash);
}

string CopyAndHash(const string &source, const string &target, idx_t expected_size) {
	std::ifstream input(source, std::ios::binary);
	if (!input) {
		throw IOException("cannot open DuckLake input %s", source);
	}
	std::ofstream out(target, std::ios::binary | std::ios::trunc);
	if (!out) {
		throw IOException("cannot create pinned input %s", target);
	}
	Hash hash;
	vector<char> buf(256 * 1024);
	idx_t size = 0;
	while (input.read(buf.data(), buf.size()) || input.gcount()) {
		auto n = input.gcount();
		hash.AddBytes(reinterpret_cast<const_data_ptr_t>(buf.data()), NumericCast<idx_t>(n));
		out.write(buf.data(), n);
		size += NumericCast<idx_t>(n);
	}
	out.close();
	if (!input.eof() || !out || size != expected_size) {
		throw IOException("incomplete DuckLake input copy: %s", source);
	}
	return Hex(hash);
}

class Statement {
public:
	Statement(sqlite3 *db, const char *sql) : db(db) {
		Check(sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr));
	}
	~Statement() {
		sqlite3_finalize(stmt);
	}
	bool Row() {
		int rc = sqlite3_step(stmt);
		if (rc == SQLITE_ROW) {
			return true;
		}
		if (rc != SQLITE_DONE) {
			Check(rc);
		}
		return false;
	}
	void Check(int rc) {
		if (rc != SQLITE_OK) {
			throw std::runtime_error(sqlite3_errmsg(db));
		}
	}
	string Text(int i) {
		auto p = sqlite3_column_text(stmt, i);
		return p ? string(reinterpret_cast<const char *>(p), sqlite3_column_bytes(stmt, i)) : "";
	}
	idx_t Number(int i) {
		auto n = sqlite3_column_int64(stmt, i);
		if (sqlite3_column_type(stmt, i) != SQLITE_INTEGER || n < 0) {
			throw std::runtime_error("invalid checkpoint integer");
		}
		return static_cast<idx_t>(n);
	}
	sqlite3 *db;
	sqlite3_stmt *stmt = nullptr;
};

static void Exec(sqlite3 *db, const char *sql) {
	if (sqlite3_exec(db, sql, nullptr, nullptr, nullptr) != SQLITE_OK) {
		throw std::runtime_error(sqlite3_errmsg(db));
	}
}

Store::Store(const string &dir, const string &binary) : directory(dir) {
	try {
		lock_fd = open((dir + "/worker.lock").c_str(), O_CREAT | O_RDWR, 0600);
		if (lock_fd < 0 || flock(lock_fd, LOCK_EX | LOCK_NB) != 0) {
			throw std::runtime_error("cannot acquire job lock: " + string(strerror(errno)));
		}
		if (sqlite3_open_v2((dir + "/state.sqlite").c_str(), &db, SQLITE_OPEN_READWRITE, nullptr) != SQLITE_OK) {
			throw std::runtime_error("cannot open job state");
		}
		sqlite3_busy_timeout(db, 10000);
		Statement completion_table(db, "SELECT 1 FROM sqlite_master WHERE name='query_completion'");
		has_output_table = completion_table.Row();
		Statement has_control(db, "SELECT 1 FROM sqlite_master WHERE type='table' AND name='control_ack'");
		if (has_control.Row()) {
			if (sqlite3_open_v2((dir + "/control.sqlite").c_str(), &control, SQLITE_OPEN_READONLY, nullptr) !=
			    SQLITE_OK) {
				throw std::runtime_error("cannot open checkpoint control queue");
			}
			sqlite3_busy_timeout(control, 10000);
			Statement ack(db, "SELECT coalesce(max(through_id),0) FROM control_ack");
			ack.Row();
			acknowledged = ack.Number(0);
		}
		Exec(db, "PRAGMA synchronous=FULL");
		Statement s(db, "SELECT input_hash, bytes, mtime_ns, sql, identity, cadence, build FROM job WHERE id=1");
		if (!s.Row()) {
			throw std::runtime_error("missing job manifest");
		}
		auto input_hash = s.Text(0);
		auto size = s.Number(1);
		auto mtime = s.Number(2);
		query = s.Text(3);
		identity = s.Text(4);
		cadence = s.Number(5);
		auto build = HashFile(binary);
		if (build != s.Text(6) || input_hash.size() != 64 ||
		    input_hash.find_first_not_of("0123456789abcdef") != string::npos ||
		    identity != Digest("qcp/1\n" + build + "\n" + input_hash + "\n" + std::to_string(size) + "\n" +
		                       std::to_string(mtime) + "\n" + query)) {
			throw std::runtime_error("input, query or worker build differs from job manifest");
		}
		Statement kind(db, "SELECT 1 FROM sqlite_master WHERE type='table' AND name='lake_source'");
		if (kind.Row()) {
			Statement lake(
			    db, "SELECT catalog,schema_name,table_name,version,table_uuid,revision,metadata_hash FROM lake_source");
			if (!lake.Row()) {
				throw std::runtime_error("missing DuckLake source");
			}
			lake_catalog = lake.Text(0);
			lake_schema = lake.Text(1);
			lake_table = lake.Text(2);
			lake_version = lake.Number(3);
			lake_uuid = lake.Text(4);
			lake_revision = lake.Text(5);
			auto metadata_hash = lake.Text(6);
			if (HashFile(dir + "/snapshot.ducklake") != metadata_hash) {
				throw std::runtime_error("DuckLake metadata copy checksum mismatch");
			}
			string spec;
			for (const auto &field : {lake_catalog, lake_schema, lake_table, std::to_string(lake_version), lake_uuid,
			                          lake_revision, metadata_hash}) {
				spec += std::to_string(field.size()) + ":" + field;
			}
			if (lake_catalog.empty() || size != spec.size() || mtime || Digest(spec) != input_hash || lake.Row()) {
				throw std::runtime_error("invalid DuckLake source identity");
			}
			return;
		}
		path = dir + "/" + input_hash + ".parquet";
		struct stat st;
		if (lstat(path.c_str(), &st) || !S_ISREG(st.st_mode) || (st.st_mode & 0222) || idx_t(st.st_size) != size) {
			throw std::runtime_error("immutable Parquet input changed or unavailable");
		}
#ifdef __APPLE__
		auto ts = st.st_mtimespec;
#else
		auto ts = st.st_mtim;
#endif
		if (idx_t(ts.tv_sec) * 1000000000ULL + ts.tv_nsec != mtime) {
			throw std::runtime_error("immutable Parquet input modification time changed");
		}
	} catch (...) {
		Close();
		throw;
	}
}

void Store::Close() {
	if (notification) {
		munmap(notification, 1);
	}
	if (notify_fd >= 0) {
		close(notify_fd);
	}
	if (control) {
		sqlite3_close(control);
	}
	if (db) {
		sqlite3_close(db);
	}
	if (lock_fd >= 0) {
		close(lock_fd);
	}
}
Store::~Store() {
	Close();
}

// Each record contains flags, signed key, count, and low/high words of the HUGEINT (little endian).
static void WriteWord(char *out, uint64_t word) {
	duckdb::Store<uint64_t>(BSwapIfBE(word), data_ptr_cast(out));
}

static uint64_t ReadWord(const unsigned char *p) {
	uint64_t n = 0;
	for (int i = 7; i >= 0; i--) {
		n = (n << 8) | p[i];
	}
	return n;
}

static string Seal(const string &identity, idx_t generation, idx_t next, bool complete, const void *bytes, size_t len) {
	Hash hash;
	hash.AddString(identity + "\n" + std::to_string(generation) + "/" + std::to_string(next) +
	               (complete ? "/1\n" : "/0\n"));
	if (len) {
		hash.AddBytes(static_cast<const_data_ptr_t>(bytes), len);
	}
	return Hex(hash);
}

void Store::BindLayout(const string &layout) {
	auto seal = Digest(identity + "/layout/" + layout);
	Statement existing(db, "SELECT layout,generation FROM lake_source CROSS JOIN progress WHERE progress.id=1");
	if (!existing.Row() || (!layout_checksum.empty() && seal != layout_checksum) ||
	    (sqlite3_column_type(existing.stmt, 0) == SQLITE_NULL ? existing.Number(1) != 0 : existing.Text(0) != seal)) {
		throw std::runtime_error("pinned DuckLake file layout changed");
	}
	layout_checksum = std::move(seal);
}

void Store::Restore(Groups &groups, idx_t total) {
	const auto start = std::chrono::steady_clock::now();
	string status;
	{
		Statement s(db, control
		                    ? "SELECT generation, cursor, status, payload, checksum FROM checkpoint_progress WHERE id=1"
		                    : "SELECT generation, cursor, status, payload, checksum FROM progress WHERE id=1");
		if (!s.Row()) {
			throw std::runtime_error("missing checkpoint");
		}
		generation = s.Number(0);
		next = s.Number(1);
		status = s.Text(2);
		complete = status == "complete";
		auto p = static_cast<const unsigned char *>(sqlite3_column_blob(s.stmt, 3));
		auto len = static_cast<size_t>(sqlite3_column_bytes(s.stmt, 3));
		if (next > total || (complete && next != total) || (!complete && status != "paused" && status != "running") ||
		    sqlite3_column_type(s.stmt, 3) != SQLITE_BLOB || len % 33 ||
		    Seal(identity, generation, next, complete, p, len) != s.Text(4)) {
			throw std::runtime_error("invalid checkpoint cursor, state or checksum");
		}
		groups.reserve(len / 33);
		for (size_t pos = 0; pos < len; pos += 33) {
			const auto row = p + pos;
			Aggregate agg;
			agg.has_sum = row[0] & 2;
			agg.count = static_cast<int64_t>(ReadWord(row + 9));
			agg.sum = hugeint_t(static_cast<int64_t>(ReadWord(row + 25)), ReadWord(row + 17));
			auto key = std::make_pair(bool(row[0] & 1), static_cast<int64_t>(ReadWord(row + 1)));
			if (row[0] > 3 || agg.count <= 0 || (!key.first && key.second) || (!agg.has_sum && agg.sum != 0)) {
				throw std::runtime_error("invalid checkpoint aggregate");
			}
			groups.emplace_back(key, agg);
		}
		if (!std::is_sorted(groups.begin(), groups.end(), KeyLess)) {
			std::sort(groups.begin(), groups.end(), KeyLess);
		}
		for (idx_t i = 1; i < groups.size(); ++i) {
			if (groups[i - 1].first == groups[i].first) {
				throw std::runtime_error("invalid checkpoint aggregate");
			}
		}
	}
	bool regenerating_output = false;
	if (has_output_table) {
		Statement prior(db, "SELECT 1 FROM query_completion WHERE id=1");
		regenerating_output = prior.Row();
	}
	if (regenerating_output) {
		Exec(db, "DELETE FROM query_completion WHERE id=1");
	}
	if (control && !complete && cadence && !regenerating_output) {
		Statement attempt(db, "UPDATE attempts SET repeats=CASE WHEN cursor=? AND ? THEN repeats+1 ELSE 0 END, "
		                      "cursor=? WHERE id=1 RETURNING repeats");
		attempt.Check(sqlite3_bind_int64(attempt.stmt, 1, next));
		attempt.Check(sqlite3_bind_int(attempt.stmt, 2, status == "running"));
		attempt.Check(sqlite3_bind_int64(attempt.stmt, 3, next));
		if (!attempt.Row()) {
			throw IOException("missing checkpoint attempt record");
		}
		auto repeats = attempt.Number(0);
		attempt.Row();
		if (repeats) {
			cadence = 1;
		}
		auto stable = std::getenv("CHECKPOINT_STABLE_CAPACITY");
		if (repeats >= 3 && (!stable || string(stable) != "1")) {
			stalled = true;
			throw IOException("no durable cursor advance across attempts; resume this job on stable capacity");
		}
	}
	if (status == "paused") {
		Exec(db,
		     control ? "UPDATE attempts SET paused=0 WHERE id=1" : "UPDATE progress SET status='running' WHERE id=1");
	}
	Trace("restored", next);
	Trace("restore_us",
	      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count());
}

idx_t Store::SampleControl(bool &pause) {
	if (!control) {
		return acknowledged;
	}
	Statement pending(control, "SELECT coalesce(max(id),0), coalesce(max(pause),0) FROM pending WHERE id>?");
	pending.Check(sqlite3_bind_int64(pending.stmt, 1, acknowledged));
	pending.Row();
	pause = pause || pending.Number(1) != 0;
	return MaxValue(acknowledged, pending.Number(0));
}

void Store::Acknowledge(idx_t through, idx_t gen) {
	if (through > acknowledged) {
		Statement ack(db, "INSERT INTO control_ack VALUES(?,?)");
		ack.Check(sqlite3_bind_int64(ack.stmt, 1, through));
		ack.Check(sqlite3_bind_int64(ack.stmt, 2, gen));
		ack.Row();
	}
}

void Store::WatchRequests() {
	if (!control) {
		return;
	}
	notify_fd = open((directory + "/control.notify").c_str(), O_RDWR);
	if (notify_fd >= 0) {
		struct stat st;
		if (fstat(notify_fd, &st) || !S_ISREG(st.st_mode) || st.st_size != 1) {
			throw IOException("invalid checkpoint notification file");
		}
		auto mapping = mmap(nullptr, 1, PROT_READ | PROT_WRITE, MAP_SHARED, notify_fd, 0);
		if (mapping == MAP_FAILED) {
			throw IOException("cannot map checkpoint notification: %s", strerror(errno));
		}
		notification = static_cast<uint8_t *>(mapping);
		// The byte is a hint. Reconstruct it from the durable queue on every launch.
		RefreshNotification();
	} else if (errno != ENOENT) {
		throw IOException("cannot open checkpoint notification: %s", strerror(errno));
	}
}

bool Store::CheckRequestQueue() {
	bool pause = false;
	auto pending = SampleControl(pause) > acknowledged;
	if (pending || notification) {
		return pending;
	}
	Statement s(db, "SELECT 1 FROM requests WHERE acknowledged IS NULL LIMIT 1");
	return s.Row();
}

bool Store::RefreshNotification() {
	// A sender holds this lock from before setting the byte through its queue commit.
	if (flock(notify_fd, LOCK_EX | LOCK_NB) != 0) {
		if (errno == EWOULDBLOCK || errno == EINTR) {
			*notification = 1; // Retry even if this was the initial queue check.
			return false;
		}
		throw IOException("cannot lock checkpoint notification: %s", strerror(errno));
	}
	bool pending;
	try {
		pending = CheckRequestQueue();
		if (*notification != pending) {
			*notification = pending;
		}
	} catch (...) {
		flock(notify_fd, LOCK_UN);
		throw;
	}
	if (flock(notify_fd, LOCK_UN) != 0) {
		throw IOException("cannot unlock checkpoint notification: %s", strerror(errno));
	}
	return pending;
}

bool Store::Requested() {
	if (!notification) {
		return CheckRequestQueue(); // Jobs prepared before the notification file existed.
	}
	const volatile uint8_t *hint = notification;
	return *hint && RefreshNotification();
}

void Store::Publish(const Groups &groups, idx_t cursor) {
	const auto start = std::chrono::steady_clock::now();
	string bytes;
	bytes.reserve(groups.size() * 33);
	for (const auto &row : groups) {
		const auto &agg = row.second;
		char record[33];
		record[0] = (row.first.first ? 1 : 0) | (agg.has_sum ? 2 : 0);
		WriteWord(record + 1, row.first.second);
		WriteWord(record + 9, agg.count);
		WriteWord(record + 17, agg.sum.lower);
		WriteWord(record + 25, agg.sum.upper);
		bytes.append(record, sizeof(record));
	}
	auto gen = generation + 1;
	auto checksum = Seal(identity, gen, cursor, false, bytes.data(), bytes.size());
	Exec(db, "BEGIN IMMEDIATE");
	try {
		if (!layout_checksum.empty() && generation == 0) {
			// Publish the file order and its first recoverable cursor atomically.
			Statement layout(db, "UPDATE lake_source SET layout=? WHERE layout IS NULL");
			layout.Check(sqlite3_bind_text(layout.stmt, 1, layout_checksum.c_str(), -1, SQLITE_TRANSIENT));
			layout.Row();
		}
		Statement request(db, "SELECT 1 FROM requests WHERE acknowledged IS NULL AND pause=1 LIMIT 1");
		bool pause = request.Row() || terminate_requested || !cadence;
		auto through = SampleControl(pause);
		Statement write(db, "UPDATE progress SET generation=?,cursor=?,status=?,payload=?,checksum=? WHERE id=1");
		write.Check(sqlite3_bind_int64(write.stmt, 1, gen));
		write.Check(sqlite3_bind_int64(write.stmt, 2, cursor));
		write.Check(sqlite3_bind_text(write.stmt, 3, (pause && !control) ? "paused" : "running", -1, SQLITE_STATIC));
		write.Check(sqlite3_bind_blob64(write.stmt, 4, bytes.empty() ? "" : bytes.data(), bytes.size(), SQLITE_STATIC));
		write.Check(sqlite3_bind_text(write.stmt, 5, checksum.c_str(), -1, SQLITE_STATIC));
		write.Row();
		if (control && pause) {
			Exec(db, "UPDATE attempts SET paused=1 WHERE id=1");
		}
		Exec(
		    db,
		    "UPDATE requests SET acknowledged=(SELECT generation FROM progress WHERE id=1) WHERE acknowledged IS NULL");
		Boundary("write", cursor, db);
		Acknowledge(through, gen);
		Exec(db, "COMMIT");
		acknowledged = through;
		generation = gen;
		next = cursor;
		complete = false;
		paused = pause;
	} catch (...) {
		sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr);
		throw;
	}
	Trace("checkpoint", cursor);
	Trace("snapshot_bytes", bytes.size());
	Trace("checkpoint_us",
	      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count());
	Boundary("committed", cursor);
	// A notice during fsync can use the checkpoint just committed. No input has advanced.
	if (!paused) {
		bool pause = terminate_requested;
		auto through = SampleControl(pause);
		if (pause || through > acknowledged) {
			Exec(db, "BEGIN IMMEDIATE");
			try {
				if (pause) {
					Exec(db, control ? "UPDATE attempts SET paused=1 WHERE id=1"
					                 : "UPDATE progress SET status='paused' WHERE id=1");
				}
				Acknowledge(through, gen);
				Exec(db, "COMMIT");
				acknowledged = through;
				paused = pause;
			} catch (...) {
				sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr);
				throw;
			}
		}
	}
	if (paused) {
		Trace("pause_durable", cursor);
	}
}

void Store::RecordOutputCompletion() {
	// This receipt records successful output delivery separately from recoverable query state.
	Exec(db, "BEGIN IMMEDIATE");
	try {
		if (!has_output_table) {
			// Older manifests may already have a completed snapshot and lack the output receipt table.
			Exec(db, "CREATE TABLE query_completion(id INTEGER PRIMARY KEY CHECK(id=1), cursor INTEGER NOT NULL, "
			         "checksum TEXT NOT NULL)");
		}
		Statement output(db, "INSERT OR REPLACE INTO query_completion SELECT 1,?,checksum FROM progress WHERE id=1");
		output.Check(sqlite3_bind_int64(output.stmt, 1, output_cursor));
		output.Row();
		Boundary("output_write", output_cursor, db);
		Exec(db, "COMMIT");
	} catch (...) {
		sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr);
		throw;
	}
	Boundary("output_commit", output_cursor);
}
} // namespace query_checkpoint
} // namespace duckdb
