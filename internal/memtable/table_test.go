package memtable

import (
	"bytes"
	"testing"
)

func TestTableSetGetAndIterator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mutates []mutation
		expect  map[string]string
	}{
		{
			name: "basic upserts",
			mutates: []mutation{
				put("a", "1"),
				put("b", "2"),
				put("a", "3"),
			},
			expect: map[string]string{"a": "3", "b": "2"},
		},
		{
			name: "tombstone removes key",
			mutates: []mutation{
				put("x", "1"),
				del("x"),
				put("y", "2"),
			},
			expect: map[string]string{"y": "2"},
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			tbl := New()
			for _, mut := range tc.mutates {
				if err := tbl.Set([]byte(mut.key), []byte(mut.value), mut.tombstone); err != nil {
					t.Fatalf("Set(%s) err=%v", mut.key, err)
				}
			}

			for key, want := range tc.expect {
				got, ok := tbl.Get([]byte(key))
				if !ok {
					t.Fatalf("expected key %q", key)
				}
				if want != string(got) {
					t.Fatalf("key %q = %q, want %q", key, got, want)
				}
			}

			iter := tbl.Iterator()
			defer iter.Close()
			var iterKeys [][]byte
			var iterVals [][]byte
			for iter.Next() {
				iterKeys = append(iterKeys, iter.Key())
				iterVals = append(iterVals, iter.Value())
			}
			if err := iter.Err(); err != nil {
				t.Fatalf("iterator err=%v", err)
			}
			if len(iterKeys) != len(tc.expect) {
				t.Fatalf("iterator len=%d want=%d", len(iterKeys), len(tc.expect))
			}
			for idx, key := range iterKeys {
				wantVal := tc.expect[string(key)]
				if wantVal == "" {
					t.Fatalf("unexpected iter key %q", key)
				}
				if wantVal != string(iterVals[idx]) {
					t.Fatalf("iter key %q value=%q want=%q", key, iterVals[idx], wantVal)
				}
				if idx > 0 && bytes.Compare(iterKeys[idx-1], key) >= 0 {
					t.Fatalf("iterator not sorted: %q then %q", iterKeys[idx-1], key)
				}
			}
		})
	}
}

type mutation struct {
	key       string
	value     string
	tombstone bool
}

func put(key, value string) mutation {
	return mutation{key: key, value: value}
}

func del(key string) mutation {
	return mutation{key: key, tombstone: true}
}

