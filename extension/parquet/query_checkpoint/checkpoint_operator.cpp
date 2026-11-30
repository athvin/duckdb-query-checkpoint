#include "query_checkpoint.hpp"
#include "parquet_multi_file_info.hpp"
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
	ScanState(ClientContext &context, Store &store, const PhysicalOperator &op)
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
		store.Restore(groups, reader.NumRowGroups());
		scan.row_group_index = store.next;
		output = groups.begin();
	}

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

	void ReadGroup(ClientContext &context) {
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
	DataChunk data;
	Groups groups;
	Groups::const_iterator output;
};

class PhysicalCheckpointAggregate : public PhysicalOperator {
public:
	PhysicalCheckpointAggregate(PhysicalPlan &plan, Store &store)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, ResultTypes(), 1), store(store) {
	}
	bool IsSource() const override {
		return true;
	}
	string GetName() const override {
		return "CHECKPOINT_PARQUET_AGGREGATE";
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		return make_uniq<ScanState>(context, store, *this);
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &in) const override {
		auto &state = in.global_state.Cast<ScanState>();
		auto total = state.reader.NumRowGroups();
		while (!store.complete) {
			auto cursor = state.scan.row_group_index;
			bool final = cursor == total;
			bool periodic = store.cadence && cursor - store.next >= store.cadence;
			if (final || periodic || terminate_requested || store.Requested()) {
				store.Publish(state.groups, cursor, final);
				if (store.paused) {
					throw InterruptException();
				}
				if (final) {
					state.output = state.groups.begin();
					break;
				}
			}
			state.ReadGroup(context.client);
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
};

class LogicalCheckpointAggregate : public LogicalExtensionOperator {
public:
	LogicalCheckpointAggregate(Store &store, vector<ColumnBinding> bindings)
	    : store(store), bindings(std::move(bindings)) {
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
		return planner.Make<PhysicalCheckpointAggregate>(store);
	}

private:
	Store &store;
	vector<ColumnBinding> bindings;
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
	if (get.function.GetName() != "read_parquet" || get.parameters.size() != 1 ||
	    get.parameters[0].type() != LogicalType::VARCHAR || get.parameters[0].IsNull() ||
	    StringValue::Get(get.parameters[0]) != store.path || !get.named_parameters.empty() || !get.children.empty() ||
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
	root = make_uniq<LogicalCheckpointAggregate>(store, root->GetColumnBindings());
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
		auto result = connection.Query(store.query, Value(store.path));
		states.Remove("parquet_query_checkpoint");
		return result;
	} catch (...) {
		states.Remove("parquet_query_checkpoint");
		throw;
	}
}
} // namespace query_checkpoint
} // namespace duckdb
