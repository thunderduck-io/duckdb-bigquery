#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"

#include "duckdb.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"

#include "bigquery_sql.hpp"
#include "storage/bigquery_catalog.hpp"
#include "storage/bigquery_delete.hpp"
#include "storage/bigquery_table_entry.hpp"
#include "storage/bigquery_transaction.hpp"

#include <iostream>

namespace duckdb {
namespace bigquery {

struct BigqueryDeleteGlobalSourceState : public GlobalSourceState {
    explicit BigqueryDeleteGlobalSourceState() : finished(false), deleted_count(0) {
    }
    bool finished;
    idx_t deleted_count;
};

BigqueryDelete::BigqueryDelete(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table, string query)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table),
      query(std::move(query)) {
}

unique_ptr<GlobalSourceState> BigqueryDelete::GetGlobalSourceState(ClientContext &context) const {
    return make_uniq<BigqueryDeleteGlobalSourceState>();
}

SourceResultType BigqueryDelete::GetDataInternal(ExecutionContext &context,
                                                 DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
    auto &gstate = input.global_state.Cast<BigqueryDeleteGlobalSourceState>();
    if (gstate.finished) {
        return SourceResultType::FINISHED;
    }

    auto &transaction = BigqueryTransaction::Get(context.client, table.catalog);
    auto bq_client = transaction.GetBigqueryClient();
    gstate.deleted_count = bq_client->ExecuteDmlQuery(query, BigqueryDmlStatementType::DML_DELETE);
    gstate.finished = true;

    chunk.SetChildCardinality(1);
    chunk.data[0].SetValue(0, Value::BIGINT(gstate.deleted_count));
    return SourceResultType::FINISHED;
}

string BigqueryDelete::GetName() const {
    return "BIGQUERY_DELETE";
}

InsertionOrderPreservingMap<string> BigqueryDelete::ParamsToString() const {
    InsertionOrderPreservingMap<string> result;
    result["Table Name"] = table.name.GetIdentifierName();
    return result;
}

// How many keys one DELETE statement carries, and how large its text may grow,
// before the batch is sent. BigQuery accepts far more than this, but a bounded
// statement keeps a wide unique key from building a multi-megabyte query.
static constexpr idx_t DELETE_BATCH_ROWS = 1000;
static constexpr idx_t DELETE_BATCH_BYTES = 512 * 1024;

struct BigqueryDeleteByKeysState : public GlobalSinkState {
    idx_t deleted_count = 0;
    //! One rendered key tuple per row, in the target's column order.
    vector<string> pending;
    idx_t pending_bytes = 0;
};

BigqueryDeleteByKeys::BigqueryDeleteByKeys(PhysicalPlan &physical_plan,
                                           LogicalOperator &op,
                                           TableCatalogEntry &table,
                                           string project_id,
                                           vector<string> key_columns_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table),
      key_columns(std::move(key_columns_p)), single_key(key_columns.size() == 1) {
    auto table_string = BigqueryUtils::FormatTableStringSimple(project_id, //
                                                               table.schema.name.GetIdentifierName(),
                                                               table.name.GetIdentifierName());
    statement_prefix = "DELETE FROM " + BigqueryUtils::WriteQuotedIdentifier(table_string) + " WHERE ";
    if (single_key) {
        statement_prefix += BigqueryUtils::WriteQuotedIdentifier(key_columns[0]);
    } else {
        string column_list;
        for (auto &column : key_columns) {
            if (!column_list.empty()) {
                column_list += ", ";
            }
            column_list += BigqueryUtils::WriteQuotedIdentifier(column);
        }
        statement_prefix += "STRUCT(" + column_list + ")";
    }
    statement_prefix += " IN (";
}

string BigqueryDeleteByKeys::GetName() const {
    return "BIGQUERY_DELETE_BY_KEYS";
}

InsertionOrderPreservingMap<string> BigqueryDeleteByKeys::ParamsToString() const {
    InsertionOrderPreservingMap<string> result;
    result["Table Name"] = table.name.GetIdentifierName();
    result["Key Columns"] = StringUtil::Join(key_columns, ", ");
    return result;
}

unique_ptr<GlobalSinkState> BigqueryDeleteByKeys::GetGlobalSinkState(ClientContext &context) const {
    return make_uniq<BigqueryDeleteByKeysState>();
}

unique_ptr<GlobalSourceState> BigqueryDeleteByKeys::GetGlobalSourceState(ClientContext &context) const {
    return make_uniq<BigqueryDeleteGlobalSourceState>();
}

static void FlushDeleteBatch(ClientContext &context,
                             TableCatalogEntry &table,
                             const string &prefix,
                             BigqueryDeleteByKeysState &gstate) {
    if (gstate.pending.empty()) {
        return;
    }
    string query = prefix + StringUtil::Join(gstate.pending, ", ") + ")";
    auto &transaction = BigqueryTransaction::Get(context, table.catalog);
    auto bq_client = transaction.GetBigqueryClient();
    gstate.deleted_count += bq_client->ExecuteDmlQuery(query, BigqueryDmlStatementType::DML_DELETE);
    gstate.pending.clear();
    gstate.pending_bytes = 0;
}

SinkResultType BigqueryDeleteByKeys::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
    auto &gstate = sink_state->Cast<BigqueryDeleteByKeysState>();
    auto row_count = chunk.size();
    for (idx_t row = 0; row < row_count; row++) {
        string tuple;
        vector<string> literals;
        literals.reserve(key_columns.size());
        bool has_null = false;
        for (idx_t column = 0; column < key_columns.size(); column++) {
            auto value = chunk.GetValue(column, row);
            if (value.IsNull()) {
                // `key IN (...)` never matches NULL, so a null key selects nothing.
                has_null = true;
                break;
            }
            string literal;
            if (!BigquerySQL::TryTransformLiteral(value, literal)) {
                throw NotImplementedException("BigQuery: cannot delete by a %s key", value.type().ToString());
            }
            literals.push_back(std::move(literal));
        }
        if (has_null) {
            continue;
        }
        if (single_key) {
            tuple = literals[0];
        } else {
            tuple = "STRUCT(" + StringUtil::Join(literals, ", ") + ")";
        }
        gstate.pending_bytes += tuple.size() + 2;
        gstate.pending.push_back(std::move(tuple));
        if (gstate.pending.size() >= DELETE_BATCH_ROWS || gstate.pending_bytes >= DELETE_BATCH_BYTES) {
            FlushDeleteBatch(context.client, table, statement_prefix, gstate);
        }
    }
    return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType BigqueryDeleteByKeys::Finalize(Pipeline &pipeline,
                                                Event &event,
                                                ClientContext &context,
                                                OperatorSinkFinalizeInput &input) const {
    auto &gstate = sink_state->Cast<BigqueryDeleteByKeysState>();
    FlushDeleteBatch(context, table, statement_prefix, gstate);
    return SinkFinalizeType::READY;
}

SourceResultType BigqueryDeleteByKeys::GetDataInternal(ExecutionContext &context,
                                                       DataChunk &chunk,
                                                       OperatorSourceInput &input) const {
    auto &gstate = sink_state->Cast<BigqueryDeleteByKeysState>();
    chunk.SetChildCardinality(1);
    chunk.data[0].SetValue(0, Value::BIGINT(gstate.deleted_count));
    return SourceResultType::FINISHED;
}

//! Rebuilds a bound key expression as a physical one over the child chunk, so
//! the key collector can format the values without re-binding anything.
static unique_ptr<Expression> CreatePhysicalKeyExpression(ClientContext &context, const Expression &expr) {
    if (BoundCastExpression::IsCast(expr)) {
        auto &cast_expr = expr.Cast<BoundFunctionExpression>();
        auto child = CreatePhysicalKeyExpression(context, BoundCastExpression::Child(cast_expr));
        if (!child) {
            return nullptr;
        }
        return BoundCastExpression::AddCastToType(context,
                                                  std::move(child),
                                                  BoundCastExpression::TargetType(cast_expr));
    }
    switch (expr.GetExpressionType()) {
    case ExpressionType::BOUND_REF: {
        // Join conditions over a projection already reference its output positionally.
        auto &ref = expr.Cast<BoundReferenceExpression>();
        return make_uniq<BoundReferenceExpression>(expr.GetReturnType(), ref.Index());
    }
    case ExpressionType::BOUND_COLUMN_REF: {
        auto &column_ref = expr.Cast<BoundColumnRefExpression>();
        return make_uniq<BoundReferenceExpression>(expr.GetReturnType(), column_ref.Binding().column_index);
    }
    default:
        return nullptr;
    }
}

PhysicalOperator &BigqueryCatalog::PlanDelete(ClientContext &context,
                                              PhysicalPlanGenerator &planner,
                                              LogicalDelete &op,
                                              PhysicalOperator &plan) {
    (void)plan;
    return PlanDelete(context, planner, op);
}

PhysicalOperator &BigqueryCatalog::PlanDelete(ClientContext &context,
                                              PhysicalPlanGenerator &planner,
                                              LogicalDelete &op) {
    BigqueryTransaction::CheckReadWrite(context, *this, "delete from tables");
    if (op.return_chunk) {
        throw BinderException("RETURNING clause is not supported.");
    }

    // This override runs before the delete's child is planned. The recognition below
    // reads the join conditions and the scan bind data of that child; both are moved
    // into the physical operators once the child is planned, so the catalog's default
    // PlanDelete (which plans the child first) cannot be used here.
    DeleteSemiJoinInfo semi_join;
    if (BigquerySQL::TryExtractDeleteSemiJoin(op, semi_join) && !semi_join.source_is_bigquery) {
        // The key set lives in a local DuckDB relation (dbt stages an incremental
        // model in a temporary table), which BigQuery cannot read. Collect the
        // keys locally and delete them in bounded batches instead.
        vector<LogicalType> key_types;
        vector<unique_ptr<Expression>> select_list;
        bool planned = semi_join.source_side != nullptr && semi_join.join != nullptr;
        if (planned) {
            for (auto &condition : semi_join.join->conditions) {
                auto &source_expression = semi_join.target_is_left ? condition.GetRHS() : condition.GetLHS();
                auto key_expression = CreatePhysicalKeyExpression(context, source_expression);
                if (!key_expression) {
                    planned = false;
                    break;
                }
                key_types.push_back(source_expression.GetReturnType());
                select_list.push_back(std::move(key_expression));
            }
        }
        if (planned) {
            auto &source_plan = planner.CreatePlan(*semi_join.source_side);
            auto &key_projection = planner.Make<PhysicalProjection>(std::move(key_types),
                                                                    std::move(select_list),
                                                                    source_plan.estimated_cardinality);
            key_projection.children.push_back(source_plan);

            auto &delete_op =
                planner.Make<BigqueryDeleteByKeys>(op, op.table, GetProjectID(), std::move(semi_join.target_columns));
            delete_op.children.push_back(key_projection);
            return delete_op;
        }
    }

    // Everything else runs as a single DML statement; BigqueryDelete reports the
    // affected rows. LogicalDeleteToSQL throws for conditions it cannot express.
    auto query = BigquerySQL::LogicalDeleteToSQL(GetProjectID(), op);
    auto &delete_op = planner.Make<BigqueryDelete>(op, op.table, query);
    return delete_op;
}

} // namespace bigquery
} // namespace duckdb
