#include "query_checkpoint.hpp"
#include "parquet_multi_file_info.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"

namespace duckdb {
namespace query_checkpoint {

static vector<LogicalType> ResultTypes() {
	return {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::HUGEINT};
}

struct IntervalJob : ClientContextState {
	explicit IntervalJob(Store &store_p) : store(store_p) {
	}
	Store &store;
	Groups saved;
	table_function_init_global_t original_init = nullptr;
	column_t key_id = 0, value_id = 0;
	idx_t cursor = 0, total = 0;
	bool restored = false, reached_boundary = false;
};

class ScanState : public GlobalTableFunctionState {
public:
	explicit ScanState(IntervalJob &job_p) : job(job_p) {
	}
	virtual bool ReadChunk(ClientContext &context) = 0;
	IntervalJob &job;
	DataChunk data;
	vector<column_t> projection;
	idx_t groups_read = 0;
	bool boundary = true, first_chunk = true;

	void Start(idx_t total) {
		if (!job.restored) {
			job.store.Restore(job.saved, total);
			job.cursor = job.store.next;
			job.total = total;
			job.restored = true;
		} else if (total != job.total) {
			throw IOException("checkpoint input layout changed");
		}
	}
	void OnDecoded(idx_t cursor) {
		if (first_chunk && data.size()) {
			Trace("decoded", cursor);
			Boundary("mid_group", cursor);
			first_chunk = false;
		}
	}
};

class ParquetScanState : public ScanState {
public:
	ParquetScanState(ClientContext &context, IntervalJob &job, const PhysicalOperator &op)
	    : ScanState(job), reader(context, OpenFileInfo(job.store.path), ParquetOptions(context)), scan(&op) {
		const auto &columns = reader.GetColumns();
		for (const char *name : {"k", "v"}) {
			idx_t i = 0;
			for (; i < columns.size(); ++i) {
				if (columns[i].name == Identifier(name)) {
					break;
				}
			}
			if (i == columns.size() || columns[i].type != LogicalType::BIGINT) {
				throw InvalidInputException("expected physical BIGINT column %s", name);
			}
			reader.column_ids.emplace_back(i);
			reader.column_indexes.emplace_back(i);
		}
		data.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
		Start(reader.NumRowGroups());
		scan.row_group_index = job.cursor;
	}
	bool ReadChunk(ClientContext &context) override {
		if (boundary) {
			if (!reader.TryInitializeScan(context, scan, local)) {
				throw InternalException("Parquet cursor unexpectedly exhausted");
			}
			reader.PrepareScan(context, scan, local);
			auto io = reader.ScheduleIO(context, scan, local);
			if (io.GetResultType() == AsyncResultType::BLOCKED) {
				io.ExecuteTasksSynchronously(context);
			}
		}
		auto result = reader.Scan(context, scan, local, data);
		while (result.GetResultType() == AsyncResultType::BLOCKED) {
			result.ExecuteTasksSynchronously(context);
			result = reader.Scan(context, scan, local, data);
		}
		OnDecoded(job.cursor);
		if (result.GetResultType() == AsyncResultType::FINISHED) {
			job.cursor = scan.row_group_index;
			return true;
		}
		if (result.GetResultType() != AsyncResultType::HAVE_MORE_OUTPUT) {
			throw InternalException("unexpected Parquet scan result");
		}
		return false;
	}

private:
	ParquetReader reader;
	ParquetReadGlobalState scan;
	ParquetReadLocalState local;
};

class LakeScanState : public ScanState {
public:
	LakeScanState(ClientContext &context, IntervalJob &job, const PhysicalOperator &op, const FunctionData &bind_data)
	    : ScanState(job), bind(bind_data.CastNoConst<MultiFileBindData>()), local(context) {
		vector<column_t> columns;
		for (auto name : {"k", "v"}) {
			auto it = std::find(bind.names.begin(), bind.names.end(), Identifier(name));
			if (it == bind.names.end()) {
				throw InvalidInputException("missing DuckLake column %s", name);
			}
			columns.push_back(it - bind.names.begin());
		}
		TableFunctionInitInput input(&bind_data, std::move(columns), {}, nullptr, nullptr, &op);
		global = job.original_init(context, input);
		auto &g = global->Cast<MultiFileGlobalState>();
		files = g.file_list.GetAllFiles();
		if (files.size() >= (idx_t(1) << 31)) {
			throw InvalidInputException("too many DuckLake files");
		}
		for (idx_t i = 0; i < files.size(); ++i) {
			order.push_back(i);
		}
		std::sort(order.begin(), order.end(), [&](idx_t a, idx_t b) { return files[a].path < files[b].path; });
		string layout;
		for (idx_t i = 0; i < order.size(); ++i) {
			auto &path = files[order[i]].path;
			if (i && path == files[order[i - 1]].path) {
				throw InvalidInputException("duplicate DuckLake file identity");
			}
			layout += std::to_string(path.size()) + ":" + path;
		}
		job.store.BindLayout(layout);
		Start(files.size() << 32);
		data.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
	}

	bool ReadChunk(ClientContext &context) override {
		auto cursor = job.cursor;
		auto ordinal = cursor >> 32;
		auto group = cursor & UINT32_MAX;
		auto idx = order[ordinal];
		auto &g = global->Cast<MultiFileGlobalState>();
		if (!file) {
			file = make_uniq<MultiFileReaderData>(files[idx]);
			file->reader = bind.multi_file_reader->CreateReader(context, *g.global_state, files[idx], idx, bind);
			if (Scan::InitializeReader(*file, bind, g.column_indexes, nullptr, context, idx, g) !=
			    ReaderInitializeType::INITIALIZED) {
				throw InternalException("unexpected file pruning in unfiltered DuckLake scan");
			}
			file->reader->PrepareReader(context, *g.global_state);
			local.job = make_uniq<ScanReadAheadJobWrapper<MultiFileScanJobState>>();
			local.job->file_index = idx;
			local.job->reader_data = *file;
			local.job->reader = file->reader;
			local.job->scan_state = bind.interface->InitializeLocalState(context, *g.global_state);
			auto type = file->reader->GetReaderType();
			if (type != "Parquet" && type != "DuckLake Inlined Data") {
				throw NotImplementedException("unsupported DuckLake file reader: %s", type);
			}
			// Claiming a Parquet batch only advances its metadata cursor. I/O starts at PrepareScan/ScheduleIO.
			for (idx_t i = 0; i <= group; ++i) {
				claimed = file->reader->TryInitializeScan(context, *g.global_state, *local.job->scan_state);
				if (!claimed && group) {
					throw InvalidInputException("invalid DuckLake row group cursor");
				}
			}
		}
		if (claimed) {
			auto &reader = *file->reader;
			auto &scan = *local.job->scan_state;
			if (boundary) {
				reader.PrepareScan(context, *g.global_state, scan);
				auto io = reader.ScheduleIO(context, *g.global_state, scan);
				if (io.GetResultType() == AsyncResultType::BLOCKED) {
					io.ExecuteTasksSynchronously(context);
				}
			}
			TableFunctionInput input(&bind, &local, &g);
			input.results_execution_mode = AsyncResultsExecutionMode::SYNCHRONOUS;
			if (!finished) {
				auto result = Scan::DecodeCurrentJob(context, input, local, g, bind, data);
				OnDecoded(cursor);
				finished = result == MultiFileDecodeResult::JOB_FINISHED;
				if (!finished || data.size()) {
					return false;
				}
			}
		}
		finished = false;
		if (!claimed || !file->reader->TryInitializeScan(context, *g.global_state, *local.job->scan_state)) {
			file->reader->FinishFile(context, *g.global_state);
			local.job.reset();
			file.reset();
			job.cursor = (ordinal + 1) << 32;
		} else {
			if (group == UINT32_MAX) {
				throw InvalidInputException("too many DuckLake row groups");
			}
			++job.cursor;
		}
		return true;
	}

private:
	using Scan = MultiFileFunction<ParquetMultiFileInfo>;
	MultiFileBindData &bind;
	unique_ptr<GlobalTableFunctionState> global;
	vector<OpenFileInfo> files;
	vector<idx_t> order;
	unique_ptr<MultiFileReaderData> file;
	MultiFileLocalState local;
	bool claimed = false;
	bool finished = false;
};

static unique_ptr<GlobalTableFunctionState> InitCheckpointScan(ClientContext &context, TableFunctionInitInput &input) {
	auto job = context.registered_state->Get<IntervalJob>("parquet_query_checkpoint");
	if (!job || !input.op || input.filters || !input.projection_ids.empty()) {
		throw InternalException("unexpected checkpoint scan initialization");
	}
	unique_ptr<ScanState> state;
	if (job->store.lake_catalog.empty()) {
		state = make_uniq<ParquetScanState>(context, *job, *input.op);
	} else {
		state = make_uniq<LakeScanState>(context, *job, *input.op, *input.bind_data);
	}
	for (auto col : input.column_ids) {
		if (col != job->key_id && col != job->value_id) {
			throw InternalException("unexpected checkpoint scan column");
		}
		state->projection.push_back(col == job->key_id ? 0 : 1);
	}
	return std::move(state);
}

static void ScanInterval(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<ScanState>();
	auto &job = state.job;
	auto &store = job.store;
	for (;;) {
		context.InterruptCheck();
		if (state.boundary) {
			if (job.cursor == job.total || (store.cadence && state.groups_read >= store.cadence) ||
			    terminate_requested || store.Requested()) {
				job.reached_boundary = true;
				return;
			}
			state.first_chunk = true;
		}
		state.data.Reset();
		state.boundary = state.ReadChunk(context);
		if (state.boundary) {
			state.groups_read++;
		}
		if (state.data.size()) {
			output.ReferenceColumns(state.data, state.projection);
			return;
		}
	}
}

static bool IsRef(const Expression &expr, ColumnBinding expected) {
	return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	       expr.Cast<BoundColumnRefExpression>().Depth() == 0 &&
	       expr.Cast<BoundColumnRefExpression>().Binding() == expected;
}

static bool IsColumn(const Expression &expr, LogicalGet &get, const char *name) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF || expr.GetReturnType() != LogicalType::BIGINT) {
		return false;
	}
	auto &ref = expr.Cast<BoundColumnRefExpression>();
	if (ref.Depth() || ref.Binding().table_index != get.table_index) {
		return false;
	}
	auto &column = get.GetColumnIndex(ref.Binding());
	return !column.IsVirtualColumn() && get.GetColumnName(column) == Identifier(name);
}

static bool Matches(LogicalOperator &root, const Store &store) {
	if (root.type != LogicalProjection::TYPE || root.children.size() != 1 ||
	    root.children[0]->type != LogicalAggregate::TYPE || root.expressions.size() != 3) {
		return false;
	}
	auto &agg = root.children[0]->Cast<LogicalAggregate>();
	if (agg.children.size() != 1 || agg.children[0]->type != LogicalGet::TYPE || agg.groups.size() != 1 ||
	    agg.expressions.size() != 2 || !agg.grouping_functions.empty() || agg.grouping_sets.size() > 1 ||
	    (!agg.grouping_sets.empty() && agg.grouping_sets[0].size() != 1)) {
		return false;
	}
	auto &get = agg.children[0]->Cast<LogicalGet>();
	// A glob or Hive partition could bind a different file or synthesize the key/value from its path.
	if (FileSystem::HasGlob(store.path) || !HivePartitioning::Parse(store.path).empty() ||
	    get.source_ordinality != OrdinalityType::WITHOUT_ORDINALITY) {
		return false;
	}
	if (store.lake_catalog.empty() &&
	    (get.function.GetName() != "read_parquet" || get.parameters.size() != 1 ||
	     get.parameters[0].type() != LogicalType::VARCHAR || get.parameters[0].IsNull() ||
	     StringValue::Get(get.parameters[0]) != store.path || !get.named_parameters.empty())) {
		return false;
	}
	if ((!store.lake_catalog.empty() && get.function.GetName() != "ducklake_scan") || !get.children.empty() ||
	    get.table_filters.HasFilters() || !IsColumn(*agg.groups[0], get, "k")) {
		return false;
	}
	auto bindings = agg.GetColumnBindings();
	for (idx_t i = 0; i < 3; ++i) {
		if (!IsRef(*root.expressions[i], bindings[i])) {
			return false;
		}
	}
	for (idx_t i = 0; i < 2; ++i) {
		if (agg.expressions[i]->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return false;
		}
		auto &expr = agg.expressions[i]->Cast<BoundAggregateExpression>();
		if (expr.IsDistinct() || expr.GetOrderBys() || expr.GetFilter() ||
		    expr.StateExportMode() != AggregateStateExportMode::NONE || expr.GetChildren().size() != i ||
		    expr.GetReturnType() != ResultTypes()[i + 1] ||
		    expr.Function().GetName() != (i == 0 ? "count_star" : "sum")) {
			return false;
		}
		if (i == 1 && !IsColumn(*expr.GetChildren()[0], get, "v")) {
			return false;
		}
	}
	return true;
}

static void Rewrite(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &root) {
	auto job = input.context.registered_state->Get<IntervalJob>("parquet_query_checkpoint");
	if (!job) {
		return;
	}
	if (!Matches(*root, job->store)) {
		throw NotImplementedException("unsupported checkpoint plan: expected SELECT k, count(*), sum(v) GROUP BY k");
	}
	auto &get = root->children[0]->children[0]->Cast<LogicalGet>();
	auto &agg = root->children[0]->Cast<LogicalAggregate>();
	job->key_id = get.GetColumnIndex(agg.groups[0]->Cast<BoundColumnRefExpression>().Binding()).GetPrimaryIndex();
	auto &sum = agg.expressions[1]->Cast<BoundAggregateExpression>();
	job->value_id =
	    get.GetColumnIndex(sum.GetChildren()[0]->Cast<BoundColumnRefExpression>().Binding()).GetPrimaryIndex();
	job->original_init = get.function.init_global;
	TableFunction scan("checkpoint_scan", {}, ScanInterval, nullptr, InitCheckpointScan);
	// The original bind data and statistics describe this pinned input. DuckLake's function info owns its scan context.
	scan.function_info = get.function.function_info;
	scan.statistics = get.function.statistics;
	scan.statistics_extended = get.function.statistics_extended;
	scan.cardinality = get.function.cardinality;
	scan.projection_pushdown = true;
	scan.verify_serialization = false;
	get.function = BoundTableFunction(scan);
}

void Register(DBConfig &config) {
	OptimizerExtension extension;
	extension.pre_optimize_function = Rewrite;
	OptimizerExtension::Register(config, std::move(extension));
}

// The native aggregate returns one row per key. Combine only the group summaries at a save boundary.
static void MergeInterval(QueryResult &result, Groups &saved) {
	Groups partial;
	partial.reserve(result.RowCount());
	while (auto chunk = result.Fetch()) {
		auto keys = chunk->data[0].Values<int64_t>();
		auto counts = chunk->data[1].Values<int64_t>();
		auto sums = chunk->data[2].Values<hugeint_t>();
		for (idx_t i = 0; i < chunk->size(); ++i) {
			auto valid = keys[i].IsValid();
			Aggregate aggregate;
			aggregate.count = counts.GetValueUnsafe(i);
			aggregate.has_sum = sums[i].IsValid();
			if (aggregate.has_sum) {
				aggregate.sum = sums.GetValueUnsafe(i);
			}
			partial.emplace_back(GroupKey(valid, valid ? keys.GetValueUnsafe(i) : 0), aggregate);
		}
	}
	if (partial.empty()) {
		return;
	}
	std::sort(partial.begin(), partial.end(), KeyLess);
	if (saved.empty()) {
		saved = std::move(partial);
		return;
	}
	// Count overlaps first so a high-cardinality repeated save only reserves the union.
	auto a = saved.begin();
	auto b = partial.begin();
	idx_t union_size = saved.size() + partial.size();
	while (a != saved.end() && b != partial.end()) {
		if (a->first == b->first) {
			--union_size;
			++a;
			++b;
		} else if (a->first < b->first) {
			++a;
		} else {
			++b;
		}
	}
	Groups merged;
	merged.reserve(union_size);
	a = saved.begin();
	b = partial.begin();
	while (a != saved.end() && b != partial.end()) {
		if (a->first == b->first) {
			a->second.count += b->second.count;
			a->second.has_sum |= b->second.has_sum;
			a->second.sum = a->second.sum + b->second.sum;
			merged.push_back(*a++);
			++b;
		} else if (a->first < b->first) {
			merged.push_back(*a++);
		} else {
			merged.push_back(*b++);
		}
	}
	merged.insert(merged.end(), a, saved.end());
	merged.insert(merged.end(), b, partial.end());
	saved = std::move(merged);
}

static unique_ptr<QueryResult> CompletedResult(ClientContext &context, const Groups &groups,
                                               const vector<Identifier> &names) {
	auto collection = make_uniq<ColumnDataCollection>(context, ResultTypes());
	DataChunk chunk;
	chunk.Initialize(context, ResultTypes());
	auto it = groups.begin();
	idx_t remaining = groups.size();
	while (remaining) {
		auto count = MinValue<idx_t>(remaining, STANDARD_VECTOR_SIZE);
		chunk.Reset();
		auto keys = FlatVector::Writer<int64_t>(chunk.data[0], count);
		auto counts = FlatVector::Writer<int64_t>(chunk.data[1], count);
		auto sums = FlatVector::Writer<hugeint_t>(chunk.data[2], count);
		for (idx_t i = 0; i < count; ++i, ++it) {
			if (it->first.first) {
				keys.WriteValue(it->first.second);
			} else {
				keys.WriteNull();
			}
			counts.WriteValue(it->second.count);
			if (it->second.has_sum) {
				sums.WriteValue(it->second.sum);
			} else {
				sums.WriteNull();
			}
		}
		chunk.CheckCardinality(count);
		collection->Append(chunk);
		remaining -= count;
	}
	return make_uniq<QueryResult>(StatementType::SELECT_STATEMENT, StatementProperties(), names, std::move(collection),
	                              context.GetClientProperties());
}

unique_ptr<QueryResult> Execute(Connection &connection, Store &store) {
	auto &states = *connection.context->registered_state;
	auto job = make_shared_ptr<IntervalJob>(store);
	states.Insert("parquet_query_checkpoint", job);
	try {
		for (;;) {
			job->reached_boundary = false;
			const auto start = std::chrono::steady_clock::now();
			auto result = store.lake_catalog.empty() ? connection.Query(store.query, Value(store.path))
			                                         : connection.Query(store.query);
			Trace("native_interval_us",
			      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start)
			          .count());
			if (result->HasError()) {
				result->ThrowError();
			}
			if (!job->restored || !job->reached_boundary) {
				throw InternalException("native aggregate did not consume a checkpoint interval");
			}
			if (job->cursor == job->total) {
				store.complete = true;
				store.output_cursor = job->total;
				if (!job->saved.empty()) {
					MergeInterval(*result, job->saved);
					result = CompletedResult(*connection.context, job->saved, result->GetNames());
				}
				states.Remove("parquet_query_checkpoint");
				return result;
			}
			MergeInterval(*result, job->saved);
			store.Publish(job->saved, job->cursor);
			if (store.paused) {
				throw InterruptException();
			}
		}
	} catch (const std::exception &ex) {
		states.Remove("parquet_query_checkpoint");
		return make_uniq<QueryResult>(ErrorData(ex));
	}
}

void PauseOutput(QueryResult &result, Store &store) {
	Groups groups;
	MergeInterval(result, groups);
	store.Publish(groups, store.output_cursor);
}
} // namespace query_checkpoint
} // namespace duckdb
