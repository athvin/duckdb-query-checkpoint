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

int main(int argc, char **argv) {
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
		auto statements = con.ExtractStatements(store.query);
		if (statements.size() != 1 || statements[0]->type != StatementType::SELECT_STATEMENT) {
			throw std::runtime_error("checkpoint jobs require a single SELECT");
		}
		const auto start = std::chrono::steady_clock::now();
		auto result = argc == 2 ? Execute(con, store) : con.Query(store.query, Value(store.path));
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
