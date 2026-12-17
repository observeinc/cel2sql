package dialect

import "strings"

// BoundLiteralWriter is implemented by a dialect that, under ConvertParameterized,
// binds every literal it can as a typed parameter.
//
// Without it a numeric placeholder is written bare, $1, and a LIKE or regex
// pattern is written into the query text. PostgreSQL resolves a bare placeholder
// from its context, and some contexts give it none: both branches of
// CASE WHEN c THEN $1 ELSE $2 END are text, so (c ? 1 : 2) > 1 compares strings
// and (c ? 1 : 0) + (d ? 1 : 0) fails, and ARRAY[$1, $2] is text[], so
// [1, 2].exists(x, x == id) fails on a bigint id. A pattern written into the
// query text is only as safe as its quoting, which depends on server settings
// such as standard_conforming_strings.
//
// A dialect that implements it gets:
//   - int, uint and double literals as typed placeholders, written by
//     WriteTypedParamPlaceholder
//   - the pattern of startsWith and endsWith as a parameter, LIKE $1 ESCAPE ...,
//     escaped for LIKE but not quoted
//   - the pattern of matches as a parameter, written by WriteRegexMatchParam
//
// Only PostgreSQL implements it today. Other dialects are unchanged.
type BoundLiteralWriter interface {
	// WriteTypedParamPlaceholder writes a placeholder typed as celTypeName, one of
	// "int", "uint" or "double". The converter passes "uint" only for a value above
	// math.MaxInt64; a smaller uint is passed as "int".
	WriteTypedParamPlaceholder(w *strings.Builder, paramIndex int, celTypeName string)

	// WriteRegexMatchParam writes a regex match of the target against the
	// pattern placeholder, which writePattern writes.
	WriteRegexMatchParam(w *strings.Builder, writeTarget, writePattern func() error, caseInsensitive bool) error
}

// GetBoundLiteralWriter returns the dialect's BoundLiteralWriter, if it implements one.
func GetBoundLiteralWriter(d Dialect) (BoundLiteralWriter, bool) {
	v, ok := d.(BoundLiteralWriter)
	return v, ok
}
