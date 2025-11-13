// Package contextlog provides context-based logging helpers.
package contextlog

import "context"

// contextKey is a type for context keys to avoid collisions
type contextKey string

const logFieldsKey contextKey = "logFields"

// WithLogFields adds logger fields to the context.
// This allows adding request-specific context that will be included in logs.
func WithLogFields(ctx context.Context, fields ...any) context.Context {
	// Merge with existing fields if present
	existing := GetLogFields(ctx)
	if existing != nil {
		fields = append(existing, fields...)
	}
	return context.WithValue(ctx, logFieldsKey, fields)
}

// GetLogFields extracts logger fields from the context.
func GetLogFields(ctx context.Context) []any {
	if fields, ok := ctx.Value(logFieldsKey).([]any); ok {
		return fields
	}
	return nil
}
