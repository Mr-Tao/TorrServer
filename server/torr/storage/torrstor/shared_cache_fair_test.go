package torrstor

import (
	"math"
	"reflect"
	"testing"
	"time"
)

func TestSharedCacheFairAllocation(t *testing.T) {
	tests := []struct {
		name string
		budget int64
		demands []allocationDemand
		want []int64
		ok bool
	}{
		{"single", 64, []allocationDemand{{8,64}}, []int64{64}, true},
		{"equal", 64, []allocationDemand{{8,64},{8,64}}, []int64{32,32}, true},
		{"ceiling", 64, []allocationDemand{{8,16},{8,64}}, []int64{16,48}, true},
		{"floor", 64, []allocationDemand{{40,64},{8,64}}, []int64{40,24}, true},
		{"remainder", 65, []allocationDemand{{8,64},{8,64}}, []int64{33,32}, true},
		{"unused", 64, []allocationDemand{{0,8},{0,16}}, []int64{8,16}, true},
		{"infeasible", 12, []allocationDemand{{8,64},{8,64}}, nil, false},
		{"invalid ceiling", 64, []allocationDemand{{16,8}}, nil, false},
		{"negative budget", -1, nil, nil, false},
		{"zero", 0, []allocationDemand{{0,64}}, []int64{0}, true},
		{"overflow safe", math.MaxInt64, []allocationDemand{{0,math.MaxInt64},{0,math.MaxInt64}}, []int64{math.MaxInt64/2+1,math.MaxInt64/2}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := fairAllocation(tt.budget, tt.demands)
			if ok != tt.ok || !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, %v; want %v, %v", got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestSharedCacheFairWorkingSet(t *testing.T) {
	const piece = int64(8 << 20)
	a := readerWindowSnapshot{state: readerState{active:true, offset:piece-1, inFlight:1}, fileLength:4*piece,
		inFlightReads: []byteInterval{{piece-1,piece+1}}}
	b := readerWindowSnapshot{state: readerState{active:true, offset:piece+5}, fileLength:4*piece}
	c := readerWindowSnapshot{state: readerState{active:true, offset:3*piece}, fileLength:4*piece}
	parked := readerWindowSnapshot{state: readerState{offset:2*piece}, fileLength:4*piece}
	if got, ok := fairWorkingSet([]readerWindowSnapshot{a,b,c,parked}, piece); !ok || got != 3*piece {
		t.Fatalf("union=%d, complete=%v", got, ok)
	}
	a.unknownInFlight = true
	if _, ok := fairWorkingSet([]readerWindowSnapshot{a}, piece); ok {
		t.Fatal("unknown in-flight range accepted")
	}
	a.unknownInFlight = false
	a.inFlightReads = nil
	if _, ok := fairWorkingSet([]readerWindowSnapshot{a}, piece); ok {
		t.Fatal("missing range accepted")
	}
}

func TestSharedCacheFairIdleSnapshot(t *testing.T) {
	c := &Cache{patchEnabled:true}
	c.allocationNominal.Store(64<<20)
	now := time.Now()
	if got := c.fairSnapshot(now, 8<<20, true); got.kind != "fixed" || !got.complete {
		t.Fatalf("never used: %+v", got)
	}
	c.idleSince = now.Add(-idleBudgetGrace)
	if got := c.fairSnapshot(now, 8<<20, true); got.kind != "idle" || !got.complete {
		t.Fatalf("idle: %+v", got)
	}
	c.closingReaders = 1
	if got := c.fairSnapshot(now, 8<<20, true); got.kind != "fixed" {
		t.Fatalf("closing reader: %+v", got)
	}
	c.closingReaders = 0
	c.muReaders.Lock()
	got := c.fairSnapshot(now, 8<<20, true)
	c.muReaders.Unlock()
	if got.complete {
		t.Fatal("busy reader registry accepted")
	}
	if got := c.fairSnapshot(now, 8<<20, false); got.kind != "fixed" {
		t.Fatalf("unregistered owner: %+v", got)
	}
}
