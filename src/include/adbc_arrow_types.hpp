//===----------------------------------------------------------------------===//
//                         DuckDB
//
// adbc_arrow_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/table/arrow.hpp"
#include "duckdb/function/table/arrow/arrow_duck_schema.hpp"

namespace adbc_scanner {
using namespace duckdb;

// Map an Arrow field to a DuckDB ArrowType. Wraps ArrowType::GetArrowLogicalType
// and additionally handles decimals wider than DuckDB's DECIMAL (precision > 38,
// e.g. MySQL's DECIMAL(41,0) for SUM(BIGINT), sent as Decimal256), which DuckDB's
// Arrow reader rejects. Those are returned as DOUBLE, matching what the DuckDB
// postgres and mysql scanners do for wide numerics.
shared_ptr<duckdb::ArrowType> AdbcGetArrowType(ClientContext &context, ArrowSchema &schema);

// The DuckDB type of the values ArrowToDuckDB produces for an Arrow field. Use this
// rather than ArrowType::GetDuckType(), which returns the *index* type of a
// dictionary-encoded field (e.g. an ENUM) while the reader writes the decoded values.
// GetDuckType(true) resolves dictionaries, but not inside fixed-size lists.
LogicalType AdbcGetDuckType(const duckdb::ArrowType &arrow_type);

// ArrowTableFunction::ArrowToDuckDB, plus a fix-up for dictionaries inside fixed-size
// lists, which it converts to vectors that crash DuckDB later on.
void AdbcArrowToDuckDB(ArrowScanLocalState &scan_state, const arrow_column_map_t &arrow_convert_data, DataChunk &output,
                       bool arrow_scan_is_projected);

// Drop-in replacement for ArrowTableFunction::PopulateArrowTableSchema that uses
// AdbcGetArrowType for each top-level column.
void AdbcPopulateArrowTableSchema(ClientContext &context, ArrowTableSchema &arrow_table,
                                  const ArrowSchema &arrow_schema);

} // namespace adbc_scanner
