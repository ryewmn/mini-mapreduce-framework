package jobs_test

import (
	"testing"

	"github.com/ryanrico/mini-mapreduce-framework/internal/jobs"
)

func TestOrderTotalsMapper_EmitsCustomerAmount(t *testing.T) {
	cases := []struct {
		name     string
		line     string
		wantKey  string
		wantVal  string
		wantEmit bool
	}{
		{"valid row", "C001,O1001,49.99", "C001", "49.99", true},
		{"valid integer amount", "C002,O1002,12", "C002", "12", true},
		{"header row skipped", "customer_id,order_id,amount", "", "", false},
		{"empty line skipped", "", "", "", false},
		{"too few fields skipped", "C001,O1001", "", "", false},
		{"non-numeric amount skipped", "C001,O1001,notanumber", "", "", false},
		{"whitespace-padded row trimmed", "  C003 , O9 , 10.50 ", "C003", "10.50", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var gotK, gotV string
			var emitted bool
			jobs.OrderTotalsMapper{}.Map("orders.csv", c.line, func(k, v string) {
				gotK, gotV = k, v
				emitted = true
			})
			if emitted != c.wantEmit {
				t.Fatalf("emit=%v, want %v", emitted, c.wantEmit)
			}
			if emitted && (gotK != c.wantKey || gotV != c.wantVal) {
				t.Fatalf("got (%q,%q), want (%q,%q)", gotK, gotV, c.wantKey, c.wantVal)
			}
		})
	}
}

func TestOrderTotalsReducer_SumsAmounts(t *testing.T) {
	var key, val string
	jobs.OrderTotalsReducer{}.Reduce("C001", []string{"49.99", "8.00", "15.25", "4.20", "99.99"}, func(k, v string) {
		key, val = k, v
	})
	if key != "C001" {
		t.Errorf("key: want %q got %q", "C001", key)
	}
	// 49.99 + 8.00 + 15.25 + 4.20 + 99.99 = 177.43
	if val != "177.43" {
		t.Errorf("val: want %q got %q", "177.43", val)
	}
}

func TestOrderTotalsReducer_SkipsGarbage(t *testing.T) {
	var val string
	jobs.OrderTotalsReducer{}.Reduce("C001", []string{"10.00", "oops", "5.50"}, func(_, v string) {
		val = v
	})
	if val != "15.50" {
		t.Errorf("expected 15.50 (garbage skipped), got %q", val)
	}
}
