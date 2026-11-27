package mongodb

import (
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestSplitStaleMempoolPinRefs(t *testing.T) {
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	cutoff := base.Add(10 * 24 * time.Hour)
	ref := func(days int, id string) *mempoolPinRef {
		return &mempoolPinRef{MogoID: primitive.NewObjectIDFromTimestamp(base.Add(time.Duration(days) * 24 * time.Hour)), Id: id}
	}
	cases := []struct {
		name  string
		refs  []*mempoolPinRef
		fresh []string
		stale []string
	}{
		{"empty", nil, nil, nil},
		{
			"all stale",
			[]*mempoolPinRef{ref(0, "a"), ref(1, "b")},
			nil,
			[]string{"a", "b"},
		},
		{
			"all fresh",
			[]*mempoolPinRef{ref(10, "a"), ref(11, "b")},
			[]string{"a", "b"},
			nil,
		},
		{
			"stale prefix then fresh, order kept",
			[]*mempoolPinRef{ref(0, "a"), ref(9, "b"), ref(10, "c"), ref(12, "d")},
			[]string{"c", "d"},
			[]string{"a", "b"},
		},
	}
	for _, c := range cases {
		fresh, stale := splitStaleMempoolPinRefs(c.refs, cutoff)
		if got, want := pinRefIDs(fresh), c.fresh; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: fresh = %v, want %v", c.name, got, want)
		}
		if got, want := pinRefIDs(stale), c.stale; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: stale = %v, want %v", c.name, got, want)
		}
	}
}

// A pin inserted exactly at the cutoff is still fresh: it has not exceeded the
// age yet.
func TestSplitStaleMempoolPinRefsBoundaryIsFresh(t *testing.T) {
	cutoff := time.Date(2026, 11, 14, 12, 0, 0, 0, time.UTC)
	refs := []*mempoolPinRef{{MogoID: primitive.NewObjectIDFromTimestamp(cutoff), Id: "edge"}}
	fresh, stale := splitStaleMempoolPinRefs(refs, cutoff)
	if len(stale) != 0 || len(fresh) != 1 {
		t.Fatalf("pin inserted at cutoff: fresh=%d stale=%d, want 1/0", len(fresh), len(stale))
	}
}

func pinRefIDs(refs []*mempoolPinRef) []string {
	if len(refs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(refs))
	for _, ref := range refs {
		ids = append(ids, ref.Id)
	}
	return ids
}

func TestMempoolPinsLookupIndexes(t *testing.T) {
	want := []indexSpec{
		{Name: "address_1", Keys: bson.D{{Key: "address", Value: 1}}},
		{Name: "metaid_1", Keys: bson.D{{Key: "metaid", Value: 1}}},
		{Name: "number_1", Keys: bson.D{{Key: "number", Value: 1}}},
		{Name: "timestamp_number_desc", Keys: bson.D{{Key: "timestamp", Value: -1}, {Key: "number", Value: -1}}},
	}
	got := mempoolPinsLookupIndexes()
	if len(got) != len(want) {
		t.Fatalf("mempoolPinsLookupIndexes() len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Name != want[i].Name || !reflect.DeepEqual(got[i].Keys, want[i].Keys) || got[i].Unique {
			t.Fatalf("mempoolPinsLookupIndexes()[%d] = %+v, want %+v (non-unique)", i, got[i], want[i])
		}
	}
}

func TestChunkStrings(t *testing.T) {
	cases := []struct {
		name  string
		items []string
		size  int
		want  [][]string
	}{
		{"empty", nil, 1000, nil},
		{"under chunk size", []string{"a", "b"}, 1000, [][]string{{"a", "b"}}},
		{
			"exact chunks",
			[]string{"a", "b", "c", "d"},
			2,
			[][]string{{"a", "b"}, {"c", "d"}},
		},
		{
			"ragged last chunk",
			[]string{"a", "b", "c", "d", "e"},
			2,
			[][]string{{"a", "b"}, {"c", "d"}, {"e"}},
		},
		{"nonpositive size falls back to single chunk", []string{"a", "b"}, 0, [][]string{{"a", "b"}}},
	}
	for _, c := range cases {
		if got := chunkStrings(c.items, c.size); !reflect.DeepEqual(got, c.want) {
			t.Fatalf("%s: chunkStrings(%v, %d) = %v, want %v", c.name, c.items, c.size, got, c.want)
		}
	}
}
