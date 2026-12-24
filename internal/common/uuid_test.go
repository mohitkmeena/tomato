package common

import "testing"

func TestNormalizeUUID(t *testing.T) {
	cases := []struct {
		in      string
		wantOK  bool
		wantVal string
	}{
		// Valid, canonical.
		{"123e4567-e89b-12d3-a456-426614174000", true, "123e4567-e89b-12d3-a456-426614174000"},

		// Valid but non-canonical input is normalised.
		{"123E4567-E89B-12D3-A456-426614174000", true, "123e4567-e89b-12d3-a456-426614174000"},
		{"{123e4567-e89b-12d3-a456-426614174000}", true, "123e4567-e89b-12d3-a456-426614174000"},
		{"  123e4567-e89b-12d3-a456-426614174000  ", true, "123e4567-e89b-12d3-a456-426614174000"},

		// The exact failure from the logs: an unset Postman variable
		// interpolated into a URL as the literal string "null".
		{"null", false, ""},
		{"NULL", false, ""},
		{"undefined", false, ""},
		{"nil", false, ""},
		{"", false, ""},
		{"   ", false, ""},

		// Arbitrary non-UUID text must not reach the database.
		{"abc", false, ""},
		{"orders", false, ""},
		{"123e4567e89b12d3a456426614174000", false, ""},      // no dashes
		{"123e4567-e89b-12d3-a456-42661417400", false, ""},   // too short
		{"123e4567-e89b-12d3-a456-4266141740000", false, ""}, // too long
		{"123e4567-e89b-12d3-a456-42661417400g", false, ""},  // non-hex
		{"1-1-1-1-1", false, ""},
		{"null/../etc/passwd", false, ""},
		{"123e4567-e89b-12d3-a456-426614174000; DROP TABLE", false, ""},
	}

	for _, c := range cases {
		got, err := NormalizeUUID(c.in)
		if c.wantOK {
			if err != nil {
				t.Errorf("NormalizeUUID(%q) unexpected error: %v", c.in, err)
				continue
			}
			if got != c.wantVal {
				t.Errorf("NormalizeUUID(%q) = %q, want %q", c.in, got, c.wantVal)
			}
		} else if err == nil {
			t.Errorf("NormalizeUUID(%q) = %q, want error", c.in, got)
		}
	}
}
