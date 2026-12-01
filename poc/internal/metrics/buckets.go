package metrics

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/metric"
)

// The explicit histogram boundaries, one set per unit (Conventions, and
// open question 3), so that any backend keeps them.
var (
	// secondsBuckets are for seconds, and costs in s/GiBy: from 1 ms to
	// about 70 minutes, doubling.
	secondsBuckets = geometric(1e-3, 2, 23)
	// bytesBuckets are for bytes: from 1 KiB to 1 TiB, by factors of 4.
	bytesBuckets = geometric(1<<10, 4, 16)
	// byteSecondsBuckets are for byte-seconds: from 1 KiB·s to 1 PiB·s, by
	// factors of 4.
	byteSecondsBuckets = geometric(1<<10, 4, 21)
	// countBuckets are for counts: from 1 to about 4 billion, by factors
	// of 4.
	countBuckets = geometric(1, 4, 17)
	// ratioBuckets are for ratios: from 1/8 to 8, doubling.
	ratioBuckets = geometric(1.0/8, 2, 7)
)

// geometric returns n boundaries from first, each factor times the last.
func geometric(first, factor float64, n int) []float64 {
	b := make([]float64, n)
	for i := range b {
		b[i] = first * math.Pow(factor, float64(i))
	}
	return b
}

// Buckets returns the boundaries of a histogram in unit: s or s/GiBy, By,
// By.s, 1, or a count in braces, such as {record}. It fails for any other
// unit, which has no set yet.
func Buckets(unit string) ([]float64, error) {
	var b []float64
	switch {
	case unit == "s" || unit == "s/GiBy":
		b = secondsBuckets
	case unit == "By":
		b = bytesBuckets
	case unit == "By.s":
		b = byteSecondsBuckets
	case unit == "1":
		b = ratioBuckets
	case len(unit) > 2 && strings.HasPrefix(unit, "{") && strings.HasSuffix(unit, "}"):
		b = countBuckets
	default:
		return nil, fmt.Errorf("metrics: no histogram boundaries for unit %q", unit)
	}
	return slices.Clone(b), nil
}

// Float64Histogram creates a histogram in unit on m, advised its unit's
// boundaries.
func Float64Histogram(m metric.Meter, name, unit, description string) (metric.Float64Histogram, error) {
	b, err := Buckets(unit)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return m.Float64Histogram(name, metric.WithUnit(unit), metric.WithDescription(description), metric.WithExplicitBucketBoundaries(b...))
}

// Int64Histogram creates a histogram in unit on m, advised its unit's
// boundaries.
func Int64Histogram(m metric.Meter, name, unit, description string) (metric.Int64Histogram, error) {
	b, err := Buckets(unit)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return m.Int64Histogram(name, metric.WithUnit(unit), metric.WithDescription(description), metric.WithExplicitBucketBoundaries(b...))
}
