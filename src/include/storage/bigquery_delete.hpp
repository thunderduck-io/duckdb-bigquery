#pragma once

#include "duckdb/execution/physical_operator.hpp"

namespace duckdb {
namespace bigquery {

class BigqueryDelete : public PhysicalOperator {
public:
    BigqueryDelete(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table, string query);

    TableCatalogEntry &table;
    string query;

public:
    // Source Interface
    unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
    SourceResultType GetDataInternal(ExecutionContext &context,
                                     DataChunk &chunk,
                                     OperatorSourceInput &input) const override;

    bool IsSource() const override {
        return true;
    }

    string GetName() const override;
    InsertionOrderPreservingMap<string> ParamsToString() const override;
};

class BigqueryDeleteByKeys : public PhysicalOperator {
public:
    BigqueryDeleteByKeys(PhysicalPlan &physical_plan,
                         LogicalOperator &op,
                         TableCatalogEntry &table,
                         string project_id,
                         vector<string> key_columns);

    TableCatalogEntry &table;
    //! Target columns the keys are matched on, in child chunk order.
    vector<string> key_columns;
    bool single_key;
    //! `DELETE FROM ... WHERE ... IN (` -- the key list is appended per batch.
    string statement_prefix;

public:
    //! Sink interface: collects the keys the child plan produces.
    bool IsSink() const override {
        return true;
    }
    bool ParallelSink() const override {
        return false;
    }
    unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
    SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
    SinkFinalizeType Finalize(Pipeline &pipeline,
                              Event &event,
                              ClientContext &context,
                              OperatorSinkFinalizeInput &input) const override;

    //! Source interface: reports how many rows the batches deleted.
    bool IsSource() const override {
        return true;
    }
    unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
    SourceResultType GetDataInternal(ExecutionContext &context,
                                     DataChunk &chunk,
                                     OperatorSourceInput &input) const override;

    string GetName() const override;
    InsertionOrderPreservingMap<string> ParamsToString() const override;
};

} // namespace bigquery
} // namespace duckdb
