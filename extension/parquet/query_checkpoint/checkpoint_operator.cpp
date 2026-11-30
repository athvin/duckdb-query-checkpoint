#include "query_checkpoint.hpp"
#include "parquet_multi_file_info.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"

namespace duckdb {
namespace query_checkpoint {

static vector<LogicalType> ResultTypes() {
	return {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::HUGEINT};
}

class ScanState : public GlobalSourceState {
public:
	virtual void ReadGroup(ClientContext &context) = 0;
	DataChunk data;
	Groups groups;
	Groups::const_iterator output;
	idx_t cursor = 0, total = 0;

	void Consume() {
		UnifiedVectorFormat keys, values;
		data.data[0].ToUnifiedFormat(keys);
		data.data[1].ToUnifiedFormat(values);
		auto k = keys.GetData<int64_t>();
		auto v = values.GetData<int64_t>();
		for (idx_t i = 0; i < data.size(); ++i) {
			auto ki = keys.sel->get_index(i);
			auto vi = values.sel->get_index(i);
			bool valid = keys.validity.RowIsValid(ki);
			auto &group = groups[{valid, valid ? k[ki] : 0}];
			++group.count;
			if (values.validity.RowIsValid(vi)) {
				group.sum += hugeint_t(v[vi]);
				group.has_sum = true;
			}
		}
	}
};
class ParquetScanState : public ScanState {
public:
	ParquetScanState(ClientContext &context, Store &store, const PhysicalOperator &op)
	    : reader(context, OpenFileInfo(store.path), ParquetOptions(context)), scan(&op) {
		const auto &columns = reader.GetColumns();
		for (const char *name : {"k", "v"}) {
			idx_t i = 0;
			for (; i < columns.size(); i++) {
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
		total = reader.NumRowGroups();
		store.Restore(groups, total);
		cursor = store.next;
		scan.row_group_index = store.next;
		output = groups.begin();
	}

	void ReadGroup(ClientContext &context) override {
		if (!reader.TryInitializeScan(context, scan, local)) {
			throw InternalException("Parquet cursor unexpectedly exhausted");
		}
		reader.PrepareScan(context, scan, local);
		auto io = reader.ScheduleIO(context, scan, local);
		if (io.GetResultType() == AsyncResultType::BLOCKED) {
			io.ExecuteTasksSynchronously(context);
		}
		bool first = true;
		while (true) {
			context.InterruptCheck();
			data.Reset();
			auto result = reader.Scan(context, scan, local, data);
			while (result.GetResultType() == AsyncResultType::BLOCKED) {
				result.ExecuteTasksSynchronously(context);
				result = reader.Scan(context, scan, local, data);
			}
			if (data.size()) {
				Consume();
				if (first) {
					Trace("decoded", local.scan_state.group_index);
					Boundary("mid_group", local.scan_state.group_index);
					first = false;
				}
			}
			if (result.GetResultType() == AsyncResultType::FINISHED) {
				cursor = scan.row_group_index;
				return;
			}
			if (result.GetResultType() != AsyncResultType::HAVE_MORE_OUTPUT) {
				throw InternalException("unexpected Parquet scan result");
			}
		}
	}

	ParquetReader reader;
	ParquetReadGlobalState scan;
	ParquetReadLocalState local;
};

// DuckLake supplies the file readers, column mapping and delete filters for its pinned snapshot.
class LakeScanState : public ScanState {
public:
	LakeScanState(ClientContext &context, Store &store, const PhysicalOperator &op, LogicalGet &get)
	    : bind(get.bind_data->Cast<MultiFileBindData>()), local(context) {
		vector<column_t> columns;
		for (auto name : {"k", "v"}) {
			auto it = std::find(bind.names.begin(), bind.names.end(), Identifier(name));
			if (it == bind.names.end()) {
				throw InvalidInputException("missing DuckLake column %s", name);
			}
			columns.push_back(it - bind.names.begin());
		}
		TableFunctionInitInput input(get.bind_data.get(), std::move(columns), {}, nullptr, nullptr, &op);
		global = get.function.init_global(context, input);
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
		store.BindLayout(layout);
		total = files.size() << 32;
		store.Restore(groups, total);
		cursor = store.next;
		output = groups.begin();
		data.Initialize(context, {LogicalType::BIGINT, LogicalType::BIGINT});
	}

	void ReadGroup(ClientContext &context) override {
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
			reader.PrepareScan(context, *g.global_state, scan);
			auto io = reader.ScheduleIO(context, *g.global_state, scan);
			if (io.GetResultType() == AsyncResultType::BLOCKED) {
				io.ExecuteTasksSynchronously(context);
			}
			TableFunctionInput input(&bind, &local, &g);
			input.results_execution_mode = AsyncResultsExecutionMode::SYNCHRONOUS;
			bool first = true;
			for (;;) {
				context.InterruptCheck();
				data.Reset();
				auto result = Scan::DecodeCurrentJob(context, input, local, g, bind, data);
				if (data.size()) {
					Consume();
					if (first) {
						Trace("decoded", cursor);
						Boundary("mid_group", cursor);
						first = false;
					}
				}
				if (result == MultiFileDecodeResult::JOB_FINISHED) {
					break;
				}
			}
		}
		if (!claimed || !file->reader->TryInitializeScan(context, *g.global_state, *local.job->scan_state)) {
			file->reader->FinishFile(context, *g.global_state);
			local.job.reset();
			file.reset();
			cursor = (ordinal + 1) << 32;
		} else {
			if (group == UINT32_MAX) {
				throw InvalidInputException("too many DuckLake row groups");
			}
			++cursor;
		}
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
};

class PhysicalCheckpointAggregate : public PhysicalOperator {
public:
	PhysicalCheckpointAggregate(PhysicalPlan &plan, Store &store, unique_ptr<LogicalOperator> lake_get_p)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, ResultTypes(), 1), store(store),
	      lake_get(std::move(lake_get_p)) {
	}
	bool IsSource() const override {
		return true;
	}
	string GetName() const override {
		return "CHECKPOINT_PARQUET_AGGREGATE";
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		if (lake_get) {
			return make_uniq<LakeScanState>(context, store, *this, lake_get->Cast<LogicalGet>());
		}
		return make_uniq<ParquetScanState>(context, store, *this);
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &in) const override {
		auto &state = in.global_state.Cast<ScanState>();
		idx_t since_save = 0;
		while (!store.complete) {
			auto cursor = state.cursor;
			bool final = cursor == state.total;
			bool periodic = store.cadence && since_save >= store.cadence;
			if (final || periodic || terminate_requested || store.Requested()) {
				store.Publish(state.groups, cursor, final);
				since_save = 0;
				if (store.paused) {
					throw InterruptException();
				}
				if (final) {
					state.output = state.groups.begin();
					break;
				}
			}
			state.ReadGroup(context.client);
			++since_save;
		}
		idx_t count = 0;
		while (state.output != state.groups.end() && count < STANDARD_VECTOR_SIZE) {
			const auto &row = *state.output++;
			chunk.data[0].Append(row.first.first ? Value::BIGINT(row.first.second) : Value(LogicalType::BIGINT));
			chunk.data[1].Append(Value::BIGINT(row.second.count));
			chunk.data[2].Append(row.second.has_sum ? Value::HUGEINT(row.second.sum) : Value(LogicalType::HUGEINT));
			count++;
		}
		chunk.CheckCardinality(count);
		return state.output == state.groups.end() ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
	}

private:
	Store &store;
	unique_ptr<LogicalOperator> lake_get;
};

class LogicalCheckpointAggregate : public LogicalExtensionOperator {
public:
	LogicalCheckpointAggregate(Store &store, vector<ColumnBinding> bindings, unique_ptr<LogicalOperator> lake_get_p)
	    : store(store), bindings(std::move(bindings)), lake_get(std::move(lake_get_p)) {
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return bindings;
	}
	void ResolveTypes() override {
		types = ResultTypes();
	}
	string GetExtensionName() const override {
		return "query_checkpoint";
	}
	bool SupportSerialization() const override {
		return false;
	}
	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		return planner.Make<PhysicalCheckpointAggregate>(store, std::move(lake_get));
	}

private:
	Store &store;
	vector<ColumnBinding> bindings;
	unique_ptr<LogicalOperator> lake_get;
};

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
	auto job = input.context.registered_state->Get<Job>("parquet_query_checkpoint");
	if (!job) {
		return;
	}
	auto &store = job->store;
	if (!Matches(*root, store)) {
		throw NotImplementedException(
		    "unsupported checkpoint plan: expected SELECT k, count(*), sum(v) FROM read_parquet(?) GROUP BY k");
	}
	auto bindings = root->GetColumnBindings();
	unique_ptr<LogicalOperator> lake_get;
	if (!store.lake_catalog.empty()) {
		lake_get = std::move(root->children[0]->children[0]);
	}
	root = make_uniq<LogicalCheckpointAggregate>(store, std::move(bindings), std::move(lake_get));
}

void Register(DBConfig &config) {
	OptimizerExtension extension;
	extension.pre_optimize_function = Rewrite;
	OptimizerExtension::Register(config, std::move(extension));
}
unique_ptr<QueryResult> Execute(Connection &connection, Store &store) {
	auto &states = *connection.context->registered_state;
	states.Insert("parquet_query_checkpoint", make_shared_ptr<Job>(store));
	try {
		auto result = store.lake_catalog.empty() ? connection.Query(store.query, Value(store.path))
		                                         : connection.Query(store.query);
		states.Remove("parquet_query_checkpoint");
		return result;
	} catch (...) {
		states.Remove("parquet_query_checkpoint");
		throw;
	}
}
} // namespace query_checkpoint
} // namespace duckdb
