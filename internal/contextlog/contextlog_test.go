package contextlog

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWithLogFields_AddsFieldsToContext(t *testing.T) {
	// Given: Empty context
	ctx := context.Background()

	// When: Adding fields to context
	ctx = WithLogFields(ctx, "key1", "value1", "key2", 42)

	// Then: Fields should be retrievable
	fields := GetLogFields(ctx)
	assert.NotNil(t, fields)
	assert.Equal(t, []any{"key1", "value1", "key2", 42}, fields)
}

func TestWithLogFields_MergesExistingFields(t *testing.T) {
	// Given: Context with existing fields
	ctx := context.Background()
	ctx = WithLogFields(ctx, "existing1", "value1")

	// When: Adding more fields
	ctx = WithLogFields(ctx, "new1", "value2")

	// Then: Both old and new fields should be present
	fields := GetLogFields(ctx)
	assert.NotNil(t, fields)
	assert.Equal(t, []any{"existing1", "value1", "new1", "value2"}, fields)
}

func TestWithLogFields_MultipleMerges(t *testing.T) {
	// Given: Empty context
	ctx := context.Background()

	// When: Adding fields in multiple calls
	ctx = WithLogFields(ctx, "field1", "value1")
	ctx = WithLogFields(ctx, "field2", "value2")
	ctx = WithLogFields(ctx, "field3", "value3")

	// Then: All fields should be present in order
	fields := GetLogFields(ctx)
	assert.NotNil(t, fields)
	assert.Equal(t, []any{
		"field1", "value1",
		"field2", "value2",
		"field3", "value3",
	}, fields)
}

func TestGetLogFields_EmptyContext(t *testing.T) {
	// Given: Empty context with no fields
	ctx := context.Background()

	// When: Getting fields from empty context
	fields := GetLogFields(ctx)

	// Then: Should return nil
	assert.Nil(t, fields)
}

func TestGetLogFields_ContextWithOtherValues(t *testing.T) {
	// Given: Context with non-logFields values
	type otherKey string
	ctx := context.Background()
	ctx = context.WithValue(ctx, otherKey("someOtherKey"), "someValue")

	// When: Getting log fields
	fields := GetLogFields(ctx)

	// Then: Should return nil (not the other value)
	assert.Nil(t, fields)
}

func TestWithLogFields_EmptyFieldsList(t *testing.T) {
	// Given: Empty context
	ctx := context.Background()

	// When: Adding empty fields list
	ctx = WithLogFields(ctx)

	// Then: Fields should be nil (variadic with no args creates nil slice)
	fields := GetLogFields(ctx)
	assert.Nil(t, fields)
}

func TestWithLogFields_PreservesContextValues(t *testing.T) {
	// Given: Context with other values
	ctx := context.Background()
	type ctxKey string
	ctx = context.WithValue(ctx, ctxKey("other"), "value")

	// When: Adding log fields
	ctx = WithLogFields(ctx, "log_field", "log_value")

	// Then: Other context values should still be accessible
	assert.Equal(t, "value", ctx.Value(ctxKey("other")))
	assert.Equal(t, []any{"log_field", "log_value"}, GetLogFields(ctx))
}
