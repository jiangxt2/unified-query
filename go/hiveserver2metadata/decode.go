package hiveserver2metadata

import (
	"fmt"

	"github.com/beltran/gohive/hiveserver"
)

func decodeRows(rowSet *hiveserver.TRowSet, labels []string) ([]map[string]any, error) {
	if rowSet == nil {
		return nil, mapping("HiveServer2 FetchResults returned no row set", nil)
	}
	if rowSet.Columns == nil {
		return nil, mapping("HiveServer2 returned unsupported row-oriented metadata", nil)
	}
	if len(rowSet.Columns) != len(labels) {
		return nil, mapping("HiveServer2 column count does not match result schema", nil)
	}
	columns := make([][]any, len(labels))
	rowCount := -1
	for index, column := range rowSet.Columns {
		values, err := decodeColumn(column)
		if err != nil {
			return nil, err
		}
		if rowCount < 0 {
			rowCount = len(values)
		} else if rowCount != len(values) {
			return nil, mapping("HiveServer2 metadata columns have inconsistent row counts", nil)
		}
		columns[index] = values
	}
	if rowCount < 0 {
		rowCount = 0
	}
	result := make([]map[string]any, rowCount)
	for rowIndex := 0; rowIndex < rowCount; rowIndex++ {
		row := make(map[string]any, len(labels))
		for columnIndex, label := range labels {
			row[label] = columns[columnIndex][rowIndex]
		}
		result[rowIndex] = row
	}
	return result, nil
}

func decodeColumn(column *hiveserver.TColumn) ([]any, error) {
	if column == nil || column.CountSetFieldsTColumn() != 1 {
		return nil, mapping("HiveServer2 metadata column must contain exactly one typed value", nil)
	}
	switch {
	case column.BoolVal != nil:
		return applyNulls(column.BoolVal.Values, column.BoolVal.Nulls)
	case column.ByteVal != nil:
		return applyNulls(column.ByteVal.Values, column.ByteVal.Nulls)
	case column.I16Val != nil:
		return applyNulls(column.I16Val.Values, column.I16Val.Nulls)
	case column.I32Val != nil:
		return applyNulls(column.I32Val.Values, column.I32Val.Nulls)
	case column.I64Val != nil:
		return applyNulls(column.I64Val.Values, column.I64Val.Nulls)
	case column.DoubleVal != nil:
		return applyNulls(column.DoubleVal.Values, column.DoubleVal.Nulls)
	case column.StringVal != nil:
		return applyNulls(column.StringVal.Values, column.StringVal.Nulls)
	case column.BinaryVal != nil:
		return applyNulls(column.BinaryVal.Values, column.BinaryVal.Nulls)
	default:
		return nil, mapping("HiveServer2 metadata column has no supported typed value", nil)
	}
}

func applyNulls[T any](values []T, bitmap []byte) ([]any, error) {
	if len(values) == 0 {
		if len(bitmap) == 0 || (len(bitmap) == 1 && bitmap[0] == 0) {
			return []any{}, nil
		}
		return nil, mapping(fmt.Sprintf(
			"HiveServer2 null bitmap has non-zero or excess padding for %d values", len(values)), nil)
	}
	expected := (len(values) + 7) / 8
	// Hive 3.1.3 ColumnBuffer.toBinary allocates 1 + BitSet.length()/8
	// bytes. BitSet.length() follows the highest set bit, so the serialized
	// bitmap may be shorter than expected and every missing bit means non-null.
	// When the last row of an exact eight-row boundary is null, the same formula
	// produces one additional zero byte after the meaningful bitmap:
	// https://github.com/apache/hive/blob/4df4d75bf1e16fe0af75aad0b4179c34c07fc975/serde/src/java/org/apache/hadoop/hive/serde2/thrift/ColumnBuffer.java#L271-L276
	hiveBoundaryPadding := len(values)%8 == 0 && len(bitmap) == expected+1 && bitmap[expected] == 0
	if len(bitmap) > expected && !hiveBoundaryPadding {
		return nil, mapping(fmt.Sprintf(
			"HiveServer2 null bitmap has non-zero or excess padding for %d values", len(values)), nil)
	}
	if len(bitmap) == expected && len(values)%8 != 0 && len(bitmap) > 0 {
		unusedMask := ^byte((1 << uint(len(values)%8)) - 1)
		if bitmap[len(bitmap)-1]&unusedMask != 0 {
			return nil, mapping("HiveServer2 null bitmap sets bits beyond the row count", nil)
		}
	}
	result := make([]any, len(values))
	for index, value := range values {
		isNull := index/8 < len(bitmap) && bitmap[index/8]&(1<<uint(index%8)) != 0
		if isNull {
			result[index] = nil
		} else {
			result[index] = value
		}
	}
	return result, nil
}
