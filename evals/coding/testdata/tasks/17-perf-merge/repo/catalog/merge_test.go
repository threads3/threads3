package catalog

import (
	"reflect"
	"testing"
)

func TestMergeUnique(t *testing.T) {
	a := []Record{
		{Key: "SKU-1", Name: "Kettle", Tags: []string{"kitchen"}},
		{Key: " ", Name: "blank"},
		{Key: "sku-2", Name: "Mug", Tags: []string{"kitchen", "kitchen"}},
	}
	b := []Record{
		{Key: "sku-1 ", Name: "Kettle v2", Tags: []string{"sale", "kitchen", "Kitchen"}},
		{Key: "SKU-3", Name: "Lamp"},
		{Key: "Sku-2", Tags: []string{"gift"}},
	}
	got := MergeUnique(a, b)
	want := []Record{
		{Key: "SKU-1", Name: "Kettle", Tags: []string{"kitchen", "sale", "Kitchen"}},
		{Key: "sku-2", Name: "Mug", Tags: []string{"kitchen", "kitchen", "gift"}},
		{Key: "SKU-3", Name: "Lamp"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %#v\nwant %#v", got, want)
	}
}

func TestMergeDoesNotTouchInputs(t *testing.T) {
	a := []Record{{Key: "k", Tags: []string{"x"}}}
	b := []Record{{Key: "K", Tags: []string{"y"}}}
	got := MergeUnique(a, b)
	got[0].Tags[0] = "changed"
	if a[0].Tags[0] != "x" || len(a[0].Tags) != 1 || b[0].Tags[0] != "y" {
		t.Fatalf("inputs modified: %v %v", a, b)
	}
}
