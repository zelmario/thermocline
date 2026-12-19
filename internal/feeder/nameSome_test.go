package feeder

import "testing"

func TestNameSome(t *testing.T) {
	if got := nameSome([]string{"a.b", "c.d"}, 10); got != "a.b, c.d" {
		t.Errorf("short list: %q", got)
	}
	if got := nameSome([]string{"a.1", "a.2", "a.3", "a.4"}, 2); got != "a.1, a.2 and 2 more" {
		t.Errorf("long list: %q", got)
	}
}
