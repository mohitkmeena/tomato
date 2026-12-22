package orders

import "testing"

func TestComputeTotal(t *testing.T) {
	cases := []struct {
		name  string
		items []Item
		want  int
	}{
		{"single item", []Item{{Name: "a", Quantity: 1, UnitPrice: 250}}, 250},
		{"two of one", []Item{{Name: "a", Quantity: 2, UnitPrice: 250}}, 500},
		{"multiple items", []Item{
			{Name: "a", Quantity: 2, UnitPrice: 250},
			{Name: "b", Quantity: 1, UnitPrice: 100},
		}, 600},
		{"empty", nil, 0},
		{"zero price", []Item{{Name: "a", Quantity: 5, UnitPrice: 0}}, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := computeTotal(c.items); got != c.want {
				t.Errorf("computeTotal() = %d, want %d", got, c.want)
			}
		})
	}
}

func TestValidateCreate(t *testing.T) {
	valid := CreateRequest{
		RestaurantID:     "rest-1",
		Items:            []Item{{Name: "pizza", Quantity: 1, UnitPrice: 100}},
		DeliveryLocation: DeliveryLocation{Lat: 12.9352, Lng: 77.6245},
	}

	// Valid request.
	if err := validateCreate(valid); err != nil {
		t.Errorf("valid request rejected: %v", err)
	}

	// Missing restaurant.
	r := valid
	r.RestaurantID = ""
	if err := validateCreate(r); err == nil {
		t.Error("expected error for missing restaurant_id")
	}

	// Empty items.
	r = valid
	r.Items = nil
	if err := validateCreate(r); err == nil {
		t.Error("expected error for empty items")
	}

	// Negative price.
	r = valid
	r.Items = []Item{{Name: "a", Quantity: 1, UnitPrice: -1}}
	if err := validateCreate(r); err == nil {
		t.Error("expected error for negative unit_price")
	}

	// Zero quantity.
	r = valid
	r.Items = []Item{{Name: "a", Quantity: 0, UnitPrice: 100}}
	if err := validateCreate(r); err == nil {
		t.Error("expected error for zero quantity")
	}

	// Invalid coordinates.
	r = valid
	r.DeliveryLocation = DeliveryLocation{Lat: 91, Lng: 0}
	if err := validateCreate(r); err == nil {
		t.Error("expected error for invalid latitude")
	}

	r = valid
	r.DeliveryLocation = DeliveryLocation{Lat: 0, Lng: 181}
	if err := validateCreate(r); err == nil {
		t.Error("expected error for invalid longitude")
	}

	// Empty item name.
	r = valid
	r.Items = []Item{{Name: "", Quantity: 1, UnitPrice: 100}}
	if err := validateCreate(r); err == nil {
		t.Error("expected error for empty item name")
	}

	// Too many items.
	r = valid
	r.Items = make([]Item, 51)
	for i := range r.Items {
		r.Items[i] = Item{Name: "x", Quantity: 1, UnitPrice: 1}
	}
	if err := validateCreate(r); err == nil {
		t.Error("expected error for too many items")
	}
}

func TestHashRequestDeterministic(t *testing.T) {
	req := CreateRequest{
		RestaurantID:     "rest-1",
		Items:            []Item{{Name: "a", Quantity: 1, UnitPrice: 100}},
		DeliveryLocation: DeliveryLocation{Lat: 1.0, Lng: 2.0},
	}
	h1 := hashRequest(req)
	h2 := hashRequest(req)
	if h1 != h2 {
		t.Errorf("hashRequest not deterministic: %s vs %s", h1, h2)
	}

	req.Items[0].Quantity = 2
	h3 := hashRequest(req)
	if h1 == h3 {
		t.Error("hashRequest should change when request changes")
	}
}
