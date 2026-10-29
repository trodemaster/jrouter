package atalk

import "testing"

func TestChecksum(t *testing.T) {
	tests := []struct {
		in   string
		want uint16
	}{
		{in: "", want: 0xFFFF},
		{in: "Maclab House", want: 0xEC38},
		{in: "jrouter", want: 0x6CC8},
		{in: "TimeZone", want: 0xBBFA},
		{in: "ASDFASDFASDF", want: 0xD08C},
	}
	for _, test := range tests {
		var h Checksum
		n, err := h.Write([]byte(test.in))
		if err != nil {
			t.Errorf("h.Write(%q) error = %v", test.in, err)
		}
		if n != len(test.in) {
			t.Errorf("h.Write(%q) n = %d, want %d", test.in, n, len(test.in))
		}
		if got, want := h.Sum(), test.want; got != want {
			t.Errorf("after h.Write(%q), h.Sum() = 0x%X, want 0x%X", test.in, got, want)
		}
	}
}
