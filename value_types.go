package icebergsql

func valueAs[T any](value any) (T, error) {
	typed, ok := value.(T)
	if !ok {
		var expected T
		return expected, failure(InvalidArgument, "expected %T, got %T", expected, value)
	}
	return typed, nil
}

func castAs[T any](value any, typ Type) (T, error) {
	var zero T
	cast, err := castValue(value, typ)
	if err != nil {
		return zero, err
	}
	return valueAs[T](cast)
}
