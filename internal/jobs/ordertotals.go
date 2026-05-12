package jobs

import (
	"strconv"
	"strings"

	"github.com/ryanrico/mini-mapreduce-framework/internal/framework"
)

// OrderTotalsMapper parses CSV rows `customer_id,order_id,amount` and
// emits (customer_id, amount). The header row and malformed rows are
// silently skipped - real pipelines would route them to a side output.
type OrderTotalsMapper struct{}

func (OrderTotalsMapper) Map(_, line string, emit func(k, v string)) {
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	parts := strings.Split(line, ",")
	if len(parts) < 3 {
		return
	}
	customer := strings.TrimSpace(parts[0])
	amount := strings.TrimSpace(parts[2])
	if customer == "" || customer == "customer_id" {
		return
	}
	if _, err := strconv.ParseFloat(amount, 64); err != nil {
		return
	}
	emit(customer, amount)
}

// OrderTotalsReducer sums amounts (float) per customer and emits with
// two-decimal formatting.
type OrderTotalsReducer struct{}

func (OrderTotalsReducer) Reduce(key string, values []string, emit func(k, v string)) {
	var total float64
	for _, v := range values {
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			continue
		}
		total += n
	}
	emit(key, strconv.FormatFloat(total, 'f', 2, 64))
}

func init() {
	register("ordertotals", "Sum order amounts per customer from a CSV (customer_id,order_id,amount)",
		func(_ Options) framework.Job {
			return framework.Job{
				Name:    "ordertotals",
				Mapper:  OrderTotalsMapper{},
				Reducer: OrderTotalsReducer{},
			}
		})
}
