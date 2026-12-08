package jsonutil

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// ParseStrict decodes a single JSON value using json.Number for numbers and rejects trailing tokens.
func ParseStrict(data string) (any, error) {
	dec := json.NewDecoder(bytes.NewBufferString(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON content")
	}
	return v, nil
}
