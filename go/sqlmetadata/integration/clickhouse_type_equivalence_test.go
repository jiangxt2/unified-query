package integration

import (
	"regexp"
	"strconv"
	"testing"
)

var (
	gravitinoDecimalTypePattern   = regexp.MustCompile(`^decimal\(([1-9][0-9]*),(0|[1-9][0-9]*)\)$`)
	gravitinoFixedCharTypePattern = regexp.MustCompile(`^char\(([1-9][0-9]*)\)$`)
	gravitinoVarCharTypePattern   = regexp.MustCompile(`^varchar\(([1-9][0-9]*)\)$`)
	gravitinoTimestampTypePattern = regexp.MustCompile(`^timestamp\((0|[1-9][0-9]*)\)$`)
)

func clickHouseTypesSemanticallyEqual(gravitinoType, directType string, nullable bool) bool {
	mapped, known := clickHouseTypeForGravitino(gravitinoType)
	if known {
		return mapped == directType || nullable && "Nullable("+mapped+")" == directType
	}
	// Gravitino exposes unsupported ClickHouse types as external types using the
	// original catalog string, so unknown types remain strict comparisons.
	return gravitinoType == directType
}

func clickHouseTypeForGravitino(gravitinoType string) (string, bool) {
	switch gravitinoType {
	case "byte":
		return "Int8", true
	case "byte unsigned":
		return "UInt8", true
	case "short":
		return "Int16", true
	case "short unsigned":
		return "UInt16", true
	case "integer":
		return "Int32", true
	case "integer unsigned":
		return "UInt32", true
	case "long":
		return "Int64", true
	case "long unsigned":
		return "UInt64", true
	case "float":
		return "Float32", true
	case "double":
		return "Float64", true
	case "string":
		return "String", true
	case "date":
		return "Date", true
	case "timestamp":
		return "DateTime", true
	case "boolean":
		return "Bool", true
	case "uuid":
		return "UUID", true
	}

	if matches := gravitinoDecimalTypePattern.FindStringSubmatch(gravitinoType); matches != nil {
		precision, precisionErr := strconv.Atoi(matches[1])
		scale, scaleErr := strconv.Atoi(matches[2])
		if precisionErr == nil && scaleErr == nil && precision <= 38 && scale <= precision {
			return "Decimal(" + matches[1] + "," + matches[2] + ")", true
		}
		return "", false
	}
	if matches := gravitinoFixedCharTypePattern.FindStringSubmatch(gravitinoType); matches != nil {
		return "FixedString(" + matches[1] + ")", true
	}
	if gravitinoVarCharTypePattern.MatchString(gravitinoType) {
		return "String", true
	}
	if matches := gravitinoTimestampTypePattern.FindStringSubmatch(gravitinoType); matches != nil {
		precision, err := strconv.Atoi(matches[1])
		if err == nil && precision <= 12 {
			return "DateTime", true
		}
	}
	return "", false
}

func TestClickHouseTypesSemanticallyEqual(t *testing.T) {
	tests := []struct {
		name          string
		gravitinoType string
		directType    string
		nullable      bool
		want          bool
	}{
		{name: "signed byte", gravitinoType: "byte", directType: "Int8", want: true},
		{name: "unsigned byte", gravitinoType: "byte unsigned", directType: "UInt8", want: true},
		{name: "signed short", gravitinoType: "short", directType: "Int16", want: true},
		{name: "unsigned short", gravitinoType: "short unsigned", directType: "UInt16", want: true},
		{name: "signed integer", gravitinoType: "integer", directType: "Int32", want: true},
		{name: "unsigned integer", gravitinoType: "integer unsigned", directType: "UInt32", want: true},
		{name: "signed long", gravitinoType: "long", directType: "Int64", want: true},
		{name: "unsigned long", gravitinoType: "long unsigned", directType: "UInt64", want: true},
		{name: "float", gravitinoType: "float", directType: "Float32", want: true},
		{name: "double", gravitinoType: "double", directType: "Float64", want: true},
		{name: "decimal", gravitinoType: "decimal(18,2)", directType: "Decimal(18,2)", want: true},
		{name: "string", gravitinoType: "string", directType: "String", want: true},
		{name: "varchar", gravitinoType: "varchar(64)", directType: "String", want: true},
		{name: "fixed char", gravitinoType: "char(16)", directType: "FixedString(16)", want: true},
		{name: "date", gravitinoType: "date", directType: "Date", want: true},
		{name: "timestamp without precision", gravitinoType: "timestamp", directType: "DateTime", want: true},
		{name: "timestamp with precision", gravitinoType: "timestamp(12)", directType: "DateTime", want: true},
		{name: "boolean", gravitinoType: "boolean", directType: "Bool", want: true},
		{name: "uuid", gravitinoType: "uuid", directType: "UUID", want: true},
		{name: "nullable string", gravitinoType: "string", directType: "Nullable(String)", nullable: true, want: true},
		{name: "nullable decimal", gravitinoType: "decimal(18,2)", directType: "Nullable(Decimal(18,2))", nullable: true, want: true},
		{name: "external type exact", gravitinoType: "LowCardinality(String)", directType: "LowCardinality(String)", want: true},
		{name: "nullable external type exact", gravitinoType: "Nullable(Array(String))", directType: "Nullable(Array(String))", nullable: true, want: true},
		{name: "wrong signedness", gravitinoType: "long unsigned", directType: "Int64", want: false},
		{name: "nullable wrapper requires nullable flag", gravitinoType: "string", directType: "Nullable(String)", want: false},
		{name: "canonical value is not native", gravitinoType: "string", directType: "string", want: false},
		{name: "case is significant", gravitinoType: "Long unsigned", directType: "UInt64", want: false},
		{name: "decimal scale mismatch", gravitinoType: "decimal(18,2)", directType: "Decimal(18,3)", want: false},
		{name: "decimal precision exceeds Gravitino", gravitinoType: "decimal(39,2)", directType: "Decimal(39,2)", want: false},
		{name: "decimal scale exceeds precision", gravitinoType: "decimal(2,3)", directType: "Decimal(2,3)", want: false},
		{name: "invalid fixed char length", gravitinoType: "char(0)", directType: "FixedString(0)", want: false},
		{name: "timestamp precision exceeds Gravitino", gravitinoType: "timestamp(13)", directType: "DateTime", want: false},
		{name: "external type mismatch", gravitinoType: "Array(String)", directType: "Array(UInt8)", want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := clickHouseTypesSemanticallyEqual(test.gravitinoType, test.directType, test.nullable); got != test.want {
				t.Fatalf("clickHouseTypesSemanticallyEqual(%q, %q, %v) = %v, want %v",
					test.gravitinoType, test.directType, test.nullable, got, test.want)
			}
		})
	}
}
