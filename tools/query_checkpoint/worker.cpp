#include "query_checkpoint.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/sql_statement.hpp"

#include <chrono>
#include <cstdio>
#include <sys/resource.h>
#include <iostream>

using namespace duckdb;
using namespace duckdb::query_checkpoint;

static void HandleTerm(int) {
	terminate_requested = 1;
}

static unique_ptr<QueryResult> Checked(unique_ptr<QueryResult> result) {
	if (result->HasError()) {
		result->ThrowError();
	}
	return result;
}

static void ConfigureExtensions(Connection &con) {
	auto directory = std::getenv("CHECKPOINT_EXTENSION_DIRECTORY");
	if (directory) {
		Checked(con.Query("SET extension_directory=" + Value(directory).ToSQLString()));
	}
}

struct LakePin {
	idx_t version;
	string uuid, revision;
};

static LakePin AttachLake(Connection &con, const string &catalog, const string &schema, const string &table,
                          const string &requested) {
	ConfigureExtensions(con);
	Checked(con.Query("LOAD ducklake"));
	string options = "READ_ONLY";
	if (requested != "latest") {
		if (requested.empty() || requested.find_first_not_of("0123456789") != string::npos) {
			throw std::runtime_error("invalid DuckLake snapshot version");
		}
		options += ", SNAPSHOT_VERSION " + requested;
	}
	Checked(con.Query("ATTACH " + Value("ducklake:" + catalog).ToSQLString() + " AS lake (" + options + ")"));
	con.BeginTransaction();
	auto version =
	    requested == "latest"
	        ? Checked(con.Query("FROM ducklake_current_snapshot('lake')"))->Fetch()->GetValue(0, 0).GetValue<int64_t>()
	        : std::stoll(requested);
	auto table_id = con.Query(
	    "SELECT t.table_uuid::VARCHAR FROM __ducklake_metadata_lake.main.ducklake_table t "
	    "JOIN __ducklake_metadata_lake.main.ducklake_schema s USING(schema_id) "
	    "WHERE s.parent_schema_id IS NULL AND lower(s.schema_name)=lower($1) AND lower(t.table_name)=lower($2) "
	    "AND t.begin_snapshot <= $3 AND coalesce(t.end_snapshot > $3, true) "
	    "AND s.begin_snapshot <= $3 AND coalesce(s.end_snapshot > $3, true) "
	    "AND EXISTS (SELECT 1 FROM lake.snapshots() WHERE snapshot_id=$3)",
	    Value(schema), Value(table), Value::BIGINT(version));
	if (table_id->HasError()) {
		table_id->ThrowError();
	}
	if (table_id->RowCount() != 1) {
		throw std::runtime_error("DuckLake snapshot or table is unavailable");
	}
	auto revision =
	    Checked(con.Query("SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake'"))
	        ->Fetch()
	        ->GetValue(0, 0)
	        .ToString();
	return {static_cast<idx_t>(version), table_id->Fetch()->GetValue(0, 0).ToString(), revision};
}

int main(int argc, char **argv) {
	if (argc == 2 && string(argv[1]) == "--install-ducklake") {
		try {
			DuckDB db(nullptr);
			Connection con(db);
			ConfigureExtensions(con);
			Checked(con.Query("INSTALL ducklake"));
			Checked(con.Query("LOAD ducklake"));
			return 0;
		} catch (const std::exception &e) {
			std::cerr << e.what() << '\n';
			return 1;
		}
	}
	if (argc == 7 && string(argv[1]) == "--pin-lake") {
		try {
			DuckDB db(nullptr);
			Connection con(db);
			auto pin = AttachLake(con, argv[2], argv[3], argv[4], argv[5]);
			Checked(con.Query("ATTACH " + Value(argv[6]).ToSQLString() + " AS checkpoint_catalog"));
			Checked(con.Query("COPY FROM DATABASE __ducklake_metadata_lake TO checkpoint_catalog"));
			auto root = Checked(con.Query("SELECT value FROM checkpoint_catalog.main.ducklake_metadata WHERE "
			                              "key='data_path' AND scope IS NULL"))
			                ->Fetch()
			                ->GetValue(0, 0)
			                .ToString();
			auto &fs = FileSystem::GetFileSystem(*con.context);
			if (!fs.IsPathAbsolute(root) && root.find("://") == string::npos) {
				Checked(con.Query("UPDATE checkpoint_catalog.main.ducklake_metadata SET value=? WHERE key='data_path' "
				                  "AND scope IS NULL",
				                  Value(fs.JoinPath(FileSystem::GetWorkingDirectory(), root))));
			}
			con.Commit();
			Checked(con.Query("DETACH checkpoint_catalog"));
			std::cout << pin.version << '\n' << pin.uuid << '\n' << pin.revision << '\n';
			return 0;
		} catch (const std::exception &e) {
			std::cerr << e.what() << '\n';
			return 1;
		}
	}
	if (argc < 2 || argc > 3 || (argc == 3 && string(argv[2]) != "--native")) {
		std::cerr << "usage: query_checkpoint ABSOLUTE_JOB_DIRECTORY [--native]\n";
		return 2;
	}
	try {
		std::signal(SIGTERM, HandleTerm);
		query_checkpoint::Store store(argv[1], argv[0]);
		DuckDB db(nullptr);
		Connection con(db);
		auto settings = con.Query("SET threads=1");
		if (settings->HasError()) {
			throw std::runtime_error(settings->GetError());
		}
		if (!store.lake_catalog.empty()) {
			auto pin = AttachLake(con, store.directory + "/snapshot.ducklake", store.lake_schema, store.lake_table,
			                      std::to_string(store.lake_version));
			if (pin.uuid != store.lake_uuid || pin.revision != store.lake_revision) {
				throw std::runtime_error("DuckLake table identity or extension revision changed");
			}
		}
		auto statements = con.ExtractStatements(store.query);
		if (statements.size() != 1 || statements[0]->type != StatementType::SELECT_STATEMENT) {
			throw std::runtime_error("checkpoint jobs require a single SELECT");
		}
		const auto start = std::chrono::steady_clock::now();
		auto result = argc == 2 ? Execute(con, store)
		                        : (store.lake_catalog.empty() ? con.Query(store.query, Value(store.path))
		                                                      : con.Query(store.query));
		Trace("query_us",
		      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count());
		struct rusage usage;
		if (getrusage(RUSAGE_SELF, &usage) == 0) {
#ifdef __APPLE__
			Trace("peak_rss_bytes", usage.ru_maxrss);
#else
			Trace("peak_rss_bytes", static_cast<idx_t>(usage.ru_maxrss) * 1024);
#endif
		}
		if (result->HasError()) {
			if (store.paused) {
				return 0;
			}
			throw std::runtime_error(result->GetError());
		}
		if (argc == 2 && !store.complete) {
			throw std::runtime_error("query finished without publishing checkpoint result");
		}
		for (idx_t col = 0; col < result->ColumnCount(); col++) {
			std::cout << (col ? "\t" : "") << result->GetTypes()[col].ToString();
		}
		std::cout << '\n';
		while (auto chunk = result->Fetch()) {
			for (idx_t row = 0; row < chunk->size(); row++) {
				for (idx_t col = 0; col < chunk->ColumnCount(); col++) {
					std::cout << (col ? "\t" : "") << chunk->GetValue(col, row).ToString();
				}
				std::cout << '\n';
			}
		}
		return 0;
	} catch (const std::exception &e) {
		std::fprintf(stderr, "%s\n", e.what());
		return 1;
	}
}
