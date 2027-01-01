package icebergsql

import (
	"errors"
	"fmt"
)

// SyntaxError identifies a location in the input SQL. Offset is a byte offset.
type SyntaxError struct {
	Offset  int
	Line    int
	Column  int
	Message string
}

// InvalidLimitError identifies a rejected [Limits] field and its supplied value.
// Use [errors.As] to inspect the cause of an [InvalidArgument] error.
type InvalidLimitError struct {
	Field string
	Value int64
}

// LimitError reports a resource budget exceeded while executing a statement.
// Use [errors.As] to inspect the estimated or measured usage in Actual.
// Name is the display label. Use [LimitError.Field] to identify the budget.
type LimitError struct {
	Name          string
	Limit, Actual int64
}

// Field returns the [Limits] field for this measurement, or an empty string
// for an unknown resource. A statement can set its own recursion ceiling.
func (e *LimitError) Field() string {
	switch e.Name {
	case "result rows":
		return MaxResultRowsField
	case "scanned rows":
		return MaxScannedRowsField
	case "working memory bytes":
		return MaxWorkingMemoryBytesField
	case "string bytes":
		return MaxStringBytesField
	case "recursion levels":
		return MaxRecursionLevelsField
	case "recursion rows":
		return MaxRecursionRowsField
	case "spill bytes":
		return MaxSpillBytesField
	default:
		return ""
	}
}

type ErrorCode string

const (
	InvalidArgument  ErrorCode = "INVALID_ARGUMENT"
	UnknownTable     ErrorCode = "TABLE_NOT_FOUND"
	UnknownColumn    ErrorCode = "COLUMN_NOT_FOUND"
	AmbiguousColumn  ErrorCode = "AMBIGUOUS_COLUMN"
	Unsupported      ErrorCode = "UNSUPPORTED_FEATURE"
	InvalidCast      ErrorCode = "INVALID_CAST"
	Overflow         ErrorCode = "NUMERIC_OVERFLOW"
	DivisionByZero   ErrorCode = "DIVISION_BY_ZERO"
	MissingParameter ErrorCode = "MISSING_PARAMETER"
	LimitExceeded    ErrorCode = "LIMIT_EXCEEDED"
	AlreadyExists    ErrorCode = "ALREADY_EXISTS"
	NotFound         ErrorCode = "NOT_FOUND"
	Conflict         ErrorCode = "CONFLICT"
	InvalidOperation ErrorCode = "INVALID_OPERATION"
)

// Error identifies a SQL error independently of its message.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
}

func (e *Error) Error() string {
	if e.Cause != nil {
		return e.Message + ": " + e.Cause.Error()
	}
	return e.Message
}
func (e *Error) Unwrap() error { return e.Cause }
func failure(code ErrorCode, format string, args ...any) error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}
func IsCode(err error, code ErrorCode) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == code
}

func (e *SyntaxError) Error() string {
	return fmt.Sprintf("%s at line %d, column %d", e.Message, e.Line, e.Column)
}

func (e *InvalidLimitError) Error() string {
	return fmt.Sprintf("%s must be nonnegative, got %d", e.Field, e.Value)
}

func (e *LimitError) Error() string {
	return fmt.Sprintf("%s limit exceeded, limit %d, actual %d", e.Name, e.Limit, e.Actual)
}
func (e *LimitError) Unwrap() error { return &Error{Code: LimitExceeded, Message: e.Error()} }
