package tracking

import (
	"testing"
	"time"

	"github.com/tomato/tomato/internal/common"
)

func TestComputeETA(t *testing.T) {
	cfg := ETAConfig{
		AverageSpeedKMH: 20,
		PickupOverhead:  3 * time.Minute,
		DropoffOverhead: 2 * time.Minute,
	}

	// ~1 km at 20 km/h = 3 min travel + 2 min drop = 5 min.
	rider := common.LatLng{Lat: 12.9352, Lng: 77.6245}
	dropoff := common.LatLng{Lat: 12.9442, Lng: 77.6245} // ~1 km north

	got := ComputeETA(cfg, rider, dropoff, false)
	want := 5 * time.Minute
	if diff := got - want; diff > 30*time.Second || diff < -30*time.Second {
		t.Errorf("ComputeETA (after pickup) = %v, want %v (±30s)", got, want)
	}

	// Before pickup: add 3 min pickup overhead → ~8 min.
	got = ComputeETA(cfg, rider, dropoff, true)
	want = 8 * time.Minute
	if diff := got - want; diff > 30*time.Second || diff < -30*time.Second {
		t.Errorf("ComputeETA (before pickup) = %v, want %v (±30s)", got, want)
	}
}

func TestComputeETAZeroDistance(t *testing.T) {
	cfg := DefaultETAConfig()
	p := common.LatLng{Lat: 12.9352, Lng: 77.6245}
	got := ComputeETA(cfg, p, p, false)
	// 0 travel + 2 min drop = 2 min.
	if got < 1*time.Minute || got > 3*time.Minute {
		t.Errorf("ComputeETA (zero distance) = %v, want ~2m", got)
	}
}

func TestETASeconds(t *testing.T) {
	cases := []struct {
		input time.Duration
		want  int
	}{
		{0, 1},
		{30 * time.Second, 1},
		{90 * time.Second, 2},
		{30 * time.Second, 1},
		{10 * time.Minute, 10},
		{25 * time.Minute, 25},
		{-5 * time.Second, 1}, // never below 1
	}
	for _, c := range cases {
		if got := ETASeconds(c.input); got != c.want {
			t.Errorf("ETASeconds(%v) = %d, want %d", c.input, got, c.want)
		}
	}
}

func TestComputeETAZeroSpeed(t *testing.T) {
	cfg := ETAConfig{AverageSpeedKMH: 0, DropoffOverhead: 1 * time.Minute}
	a := common.LatLng{Lat: 0, Lng: 0}
	b := common.LatLng{Lat: 0.01, Lng: 0}
	// Should not panic or return 0; defensive path uses 5.5 m/s.
	got := ComputeETA(cfg, a, b, false)
	if got <= 0 {
		t.Errorf("ComputeETA with zero speed = %v, want > 0", got)
	}
}
