package tracking

import (
	"math"
	"time"

	"github.com/tomato/tomato/internal/common"
)

// ETAConfig carries the tunables for the estimate.
//
// This is a straight-line estimate: Haversine distance divided by a constant
// speed, plus fixed pickup and drop-off overheads. It is NOT a traffic-aware
// routing prediction, and the README says so.
type ETAConfig struct {
	AverageSpeedKMH float64
	PickupOverhead  time.Duration
	DropoffOverhead time.Duration
}

// DefaultETAConfig matches the documented defaults.
func DefaultETAConfig() ETAConfig {
	return ETAConfig{
		AverageSpeedKMH: 20,
		PickupOverhead:  3 * time.Minute,
		DropoffOverhead: 2 * time.Minute,
	}
}

// ComputeETA estimates remaining delivery time.
//
// beforePickup adds the pickup overhead once, because the rider still has to
// reach the restaurant and collect the order.
func ComputeETA(cfg ETAConfig, rider, dropoff common.LatLng, beforePickup bool) time.Duration {
	distM := common.HaversineMeters(rider, dropoff)
	speedMS := (cfg.AverageSpeedKMH * 1000) / 3600
	if speedMS <= 0 {
		speedMS = 5.5 // defensive: ~20 km/h
	}

	travel := time.Duration(distM/speedMS) * time.Second

	total := travel + cfg.DropoffOverhead
	if beforePickup {
		total += cfg.PickupOverhead
	}
	return total
}

// ETASeconds rounds a duration to whole minutes, never below one minute while
// the delivery is still in progress.
func ETASeconds(d time.Duration) int {
	mins := int(math.Round(d.Minutes()))
	if mins < 1 {
		mins = 1
	}
	return mins
}
