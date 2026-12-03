package torrstor

import (
	"fmt"
	"runtime/metrics"
	"time"

	"server/log"
	"server/torr/utils"
)

// Process metrics are reported once per process, not once per torrent.
// All counters are cumulative; take differences between benchmark endpoints.
// CPU classes are runtime estimates, not wall time.
var processMetricNames = []string{
	"/gc/cycles/automatic:gc-cycles",
	"/gc/cycles/forced:gc-cycles",
	"/gc/heap/allocs:bytes",
	"/gc/heap/allocs:objects",
	"/gc/heap/live:bytes",
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/heap/released:bytes",
	"/memory/classes/total:bytes",
	"/cpu/classes/gc/total:cpu-seconds",
	"/cpu/classes/scavenge/total:cpu-seconds",
}

func newProcessSamples() []metrics.Sample {
	samples := make([]metrics.Sample, len(processMetricNames))
	for i, name := range processMetricNames {
		samples[i].Name = name
	}
	return samples
}

func processStatsLoop() {
	samples := newProcessSamples()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		metrics.Read(samples)
		g := utils.FreeOSMemGCStats()
		log.TLogln(fmt.Sprintf("[GC process cumulative] requests=%d skipped_busy=%d skipped_interval=%d skipped_disabled=%d scheduled=%d started=%d completed=%d elapsed_ns=%d",
			g.Requests, g.SkippedBusy, g.SkippedInterval, g.SkippedDisabled, g.Scheduled, g.Started, g.Completed, g.ElapsedNs))
		// Avoid panicking if a future runtime drops or changes a metric.
		valid := true
		for i, s := range samples {
			want := metrics.KindUint64
			if i >= 8 {
				want = metrics.KindFloat64
			}
			if s.Value.Kind() != want {
				valid = false
				break
			}
		}
		if !valid {
			log.TLogln("[RUNTIME process] unsupported metrics")
			continue
		}
		log.TLogln(fmt.Sprintf("[RUNTIME process cumulative] auto_gc=%d forced_gc=%d alloc_bytes=%d alloc_objects=%d live_bytes=%d heap_objects_bytes=%d heap_released_bytes=%d total_bytes=%d gc_cpu_s=%.6f scavenge_cpu_s=%.6f",
			samples[0].Value.Uint64(), samples[1].Value.Uint64(),
			samples[2].Value.Uint64(), samples[3].Value.Uint64(),
			samples[4].Value.Uint64(), samples[5].Value.Uint64(),
			samples[6].Value.Uint64(), samples[7].Value.Uint64(),
			samples[8].Value.Float64(), samples[9].Value.Float64()))
	}
}
