package common

import (
	"math"
	"testing"
)

func TestHaversineMeters(t *testing.T) {
	const epsilon = 1.0 // 1 metre tolerance

	cases := []struct {
		name string
		a, b LatLng
		want float64
	}{
		{
			name: "same point",
			a:    LatLng{Lat: 12.9352, Lng: 77.6245},
			b:    LatLng{Lat: 12.9352, Lng: 77.6245},
			want: 0,
		},
		{
			name: "one degree latitude ≈ 111.2 km",
			a:    LatLng{Lat: 0, Lng: 0},
			b:    LatLng{Lat: 1, Lng: 0},
			want: 111195,
		},
		{
			name: "Bangalore cross street ≈ 1 km",
			a:    LatLng{Lat: 12.9352, Lng: 77.6245},
			b:    LatLng{Lat: 12.9442, Lng: 77.6245},
			want: 1000,
		},
		{
			name: "antipodal points ≈ half circumference",
			a:    LatLng{Lat: 0, Lng: 0},
			b:    LatLng{Lat: 0, Lng: 180},
			want: math.Pi * 6371000,
		},
		{
			name: "one degree longitude at equator ≈ 111.2 km",
			a:    LatLng{Lat: 0, Lng: 0},
			b:    LatLng{Lat: 0, Lng: 1},
			want: 111195,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := HaversineMeters(c.a, c.b)
			if math.Abs(got-c.want) > epsilon {
				t.Errorf("HaversineMeters(%v, %v) = %.2f, want %.2f (±%.1f)",
					c.a, c.b, got, c.want, epsilon)
			}
		})
	}
}

func TestLatLngValid(t *testing.T) {
	cases := []struct {
		p    LatLng
		want bool
	}{
		{LatLng{0, 0}, true},
		{LatLng{12.9352, 77.6245}, true},
		{LatLng{-90, -180}, true},
		{LatLng{90, 180}, true},
		{LatLng{91, 0}, false},
		{LatLng{-91, 0}, false},
		{LatLng{0, 181}, false},
		{LatLng{0, -181}, false},
	}
	for _, c := range cases {
		if got := c.p.Valid(); got != c.want {
			t.Errorf("LatLng(%v).Valid() = %v, want %v", c.p, got, c.want)
		}
	}
}
