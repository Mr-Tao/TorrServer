package torrstor

import (
	"runtime/metrics"
	"testing"
)

func TestProcessTelemetryMetrics(t *testing.T) {
	samples := newProcessSamples()
	metrics.Read(samples)
	for i, sample := range samples {
		want := metrics.KindUint64
		if i >= 8 {
			want = metrics.KindFloat64
		}
		if got := sample.Value.Kind(); got != want {
			t.Errorf("%s: kind %v, want %v", sample.Name, got, want)
		}
	}
}
