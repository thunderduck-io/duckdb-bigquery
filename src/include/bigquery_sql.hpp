#pragma once

#include "duckdb.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/constraints/list.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/table_filter.hpp"

#include "bigquery_utils.hpp"

#include <functional>

namespace duckdb {
struct ColumnBinding;
class Expression;
class LogicalComparisonJoin;
class LogicalGet;
class TableCatalogEntry;

namespace bigquery {

//! The operands of a DELETE whose condition is a key lookup against a staging
//! relation, i.e. `DELETE FROM t WHERE key IN (SELECT key FROM staging)`.
struct DeleteSemiJoinInfo {
    //! The semi join the delete condition reduces to.
    LogicalComparisonJoin *join = nullptr;
    //! Whether the target table is the left operand of that join.
    bool target_is_left = true;
    //! The operand that produces the keys.
    LogicalOperator *source_side = nullptr;
    //! The BigQuery relation the keys come from, when that operand scans one.
    optional_ptr<TableCatalogEntry> source_table;
    //! Whether that operand is a relation of this project (rather than a local table).
    bool source_is_bigquery = false;
    //! Target column names, one per join condition, in condition order.
    vector<string> target_columns;
    //! Matching staging column names; only filled when the staging side is a relation here.
    vector<string> source_columns;
    //! Whether the key operand filters its rows. Planning that operand locally honors
    //! the filters, but rendering it as a subquery cannot express them.
    bool source_has_filters = false;
};

struct BigquerySQL {
public:
    static string ExtractFilters(LogicalOperator &child);
    static string TransformFilters(const TableFilterSet &filters,
                                   const std::function<string(idx_t)> &column_name_resolver);
    static string TransformFilter(const string &column_name, const TableFilter &filter);
    static bool TryTransformBoundFilter(
        Expression &expr,
        const std::function<bool(const ColumnBinding &, string &)> &column_sql_resolver,
        const std::function<bool(const ColumnBinding &, string &)> &integral_floating_sql_resolver,
        string &filter_sql);
    static bool TryTransformBoundScalarExpression(
        Expression &expr,
        const std::function<bool(const ColumnBinding &, string &)> &column_sql_resolver,
        string &expression_sql);
    static bool TryTransformBoundFilterScalarExpression(
        Expression &expr,
        const std::function<bool(const ColumnBinding &, string &)> &column_sql_resolver,
        const std::function<bool(const ColumnBinding &, string &)> &integral_floating_sql_resolver,
        string &expression_sql);
    static bool TryTransformBoundGroupScalarExpression(
        Expression &expr,
        const std::function<bool(const ColumnBinding &, string &)> &column_sql_resolver,
        string &expression_sql);
    static bool TryTransformBoundIntegralFloatingExpression(
        Expression &expr,
        const std::function<bool(const ColumnBinding &, string &)> &column_sql_resolver,
        const std::function<bool(const ColumnBinding &, string &)> &integral_floating_sql_resolver,
        string &expression_sql);
    static bool TryTransformLogicalGetFilters(const LogicalGet &get, string &filter_sql);
    static string CreateSubquerySourceSQL(const string &query, const string &alias);

    static string AlterTableInfoToSQL(const string &project_id, const AlterTableInfo &info);
    static string CreateSchemaInfoToSQL(const string &project_id, const CreateSchemaInfo &info);
    static string CreateTableInfoToSQL(const string &project_id, const CreateTableInfo &info);
    static string CreateViewInfoToSQL(const string &project_id, const CreateViewInfo &info);
    static string DropInfoToSQL(const string &project_id, const DropInfo &info);

    static string LogicalUpdateToSQL(const string &project_id, LogicalUpdate &lu);
    static string LogicalDeleteToSQL(const string &project_id, LogicalDelete &ld);

    static bool TryExtractDeleteSemiJoin(LogicalDelete &ld, DeleteSemiJoinInfo &info);
    static bool TryTransformLiteral(const Value &value, string &literal_sql);

    static string BigqueryColumnToSQL(const ColumnDefinition &column);
    static string BigqueryColumnsToSQL(const ColumnList &columns, const vector<unique_ptr<Constraint>> &constraints);
    static string BigqueryOptionsToSQL(const unordered_map<string, string> &options);

    static string ColumnsFromInformationSchemaQuery(const string &project_id, const vector<string> &datasets);
    static string ColumnsFromInformationSchemaQuery(const string &project_id,
                                                    const string &dataset,
                                                    const bool include_order_by = true);
};

} // namespace bigquery
} // namespace duckdb
