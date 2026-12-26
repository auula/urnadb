// Copyright 2022 Leon Ding <ding_ms@outlook.com> https://urnadb.github.io

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at

//     http://www.apache.org/licenses/LICENSE-2.0

// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"io/fs"
	"testing"

	"github.com/auula/urnadb/types"
	"github.com/auula/urnadb/vfs"
	"github.com/stretchr/testify/assert"
)

func TestVariantsService_Increment(t *testing.T) {
	storage, err := vfs.OpenFS(&vfs.Options{
		FSPerm:    fs.FileMode(0755),
		Path:      t.TempDir(),
		Threshold: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		assert.NoError(t, storage.CloseFS())
	})

	vs := NewVariantsServiceImpl(storage)

	tests := []struct {
		name     string
		input    any
		expected float64
	}{
		{"float64 variant", 10.5, 11.5},
		{"int64 variant", int64(10), 11},
		// msgpack 会把小整数解码为 int8
		{"small int variant", 10, 11},
		// msgpack 会把 128 ~ 255 的整数解码为 uint8
		{"uint8 variant", 200, 201},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := vs.SetVariant(tt.name, types.NewVariant(tt.input), 0)
			assert.NoError(t, err)

			var result float64
			assert.NotPanics(t, func() {
				result, err = vs.Increment(tt.name, 1)
			})
			assert.NoError(t, err)
			assert.Equal(t, tt.expected, result)

			variant, err := vs.GetVariant(tt.name)
			assert.NoError(t, err)
			assert.Equal(t, tt.expected, variant.Value)
		})
	}

	t.Run("string variant", func(t *testing.T) {
		err := vs.SetVariant("string variant", types.NewVariant("hello"), 0)
		assert.NoError(t, err)

		_, err = vs.Increment("string variant", 1)
		assert.Error(t, err)
	})
}
