package column

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSortIndexSnapshotRestore(t *testing.T) {
	input := NewCollection()
	input.CreateColumn("name", ForString())
	assert.NoError(t, input.CreateSortIndex("sorted_name", "name"))

	// Include duplicates and an explicitly empty value.
	for _, name := range []string{"bob", "alice", "bob", "", "dan"} {
		_, err := input.Insert(func(r Row) error {
			r.SetString("name", name)
			return nil
		})
		assert.NoError(t, err)
	}

	// A missing value must not be indexed as an empty key.
	_, err := input.Insert(func(r Row) error {
		return nil
	})
	assert.NoError(t, err)

	var snapshot bytes.Buffer
	assert.NoError(t, input.Snapshot(&snapshot))

	expected := []uint32{3, 1, 0, 2, 4}
	check := func(t *testing.T, output *Collection) {
		var got []uint32
		assert.NoError(t, output.Query(func(txn *Txn) error {
			return txn.Ascend("sorted_name", func(idx uint32) {
				got = append(got, idx)
			})
		}))
		assert.Equal(t, expected, got)
	}

	t.Run("index before restore", func(t *testing.T) {
		output := NewCollection()
		output.CreateColumn("name", ForString())
		assert.NoError(t, output.CreateSortIndex("sorted_name", "name"))
		assert.NoError(t, output.Restore(bytes.NewReader(snapshot.Bytes())))
		check(t, output)
	})

	t.Run("index after restore", func(t *testing.T) {
		output := NewCollection()
		output.CreateColumn("name", ForString())
		assert.NoError(t, output.Restore(bytes.NewReader(snapshot.Bytes())))
		assert.NoError(t, output.CreateSortIndex("sorted_name", "name"))
		check(t, output)
	})
}

func TestSortIndexSnapshotDuplicateUpdates(t *testing.T) {
	input := NewCollection()
	input.CreateColumn("name", ForString())
	assert.NoError(t, input.CreateSortIndex("sorted_name", "name"))

	for _, name := range []string{"bob", "bob", "dan"} {
		_, err := input.Insert(func(r Row) error {
			r.SetString("name", name)
			return nil
		})
		assert.NoError(t, err)
	}

	var snapshot bytes.Buffer
	assert.NoError(t, input.Snapshot(&snapshot))

	output := NewCollection()
	output.CreateColumn("name", ForString())
	assert.NoError(t, output.CreateSortIndex("sorted_name", "name"))
	assert.NoError(t, output.Restore(bytes.NewReader(snapshot.Bytes())))

	// Updating one of the duplicate keys must not remove the other one.
	assert.NoError(t, output.QueryAt(0, func(r Row) error {
		r.SetString("name", "zoe")
		return nil
	}))

	var got []uint32
	assert.NoError(t, output.Query(func(txn *Txn) error {
		return txn.Ascend("sorted_name", func(idx uint32) {
			got = append(got, idx)
		})
	}))
	assert.Equal(t, []uint32{1, 2, 0}, got)

	// Deleting the updated row must remove its new key as well.
	assert.True(t, output.DeleteAt(0))
	got = got[:0]
	assert.NoError(t, output.Query(func(txn *Txn) error {
		return txn.Ascend("sorted_name", func(idx uint32) {
			got = append(got, idx)
		})
	}))
	assert.Equal(t, []uint32{1, 2}, got)
}

func TestSortIndexSnapshotMultiChunk(t *testing.T) {
	const count = 20_000

	input := NewCollection()
	input.CreateColumn("name", ForString())
	assert.NoError(t, input.CreateSortIndex("sorted_name", "name"))
	for i := 0; i < count; i++ {
		_, err := input.Insert(func(r Row) error {
			r.SetString("name", strconv.Itoa(i%100))
			return nil
		})
		assert.NoError(t, err)
	}

	var snapshot bytes.Buffer
	assert.NoError(t, input.Snapshot(&snapshot))

	output := NewCollection()
	output.CreateColumn("name", ForString())
	assert.NoError(t, output.CreateSortIndex("sorted_name", "name"))
	assert.NoError(t, output.Restore(bytes.NewReader(snapshot.Bytes())))

	var previous string
	var restored int
	assert.NoError(t, output.Query(func(txn *Txn) error {
		name := txn.String("name")
		return txn.Ascend("sorted_name", func(idx uint32) {
			value, ok := name.Get()
			assert.True(t, ok)
			assert.LessOrEqual(t, previous, value)
			previous = value
			restored++
		})
	}))
	assert.Equal(t, count, restored)
}
