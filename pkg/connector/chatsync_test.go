package connector

import "testing"

func TestIsLimitRaised(t *testing.T) {
	for _, test := range []struct {
		before, now int
		want        bool
	}{
		{15, -1, true}, {0, -1, true}, {15, 30, true},
		{-1, -1, false}, {-1, 15, false}, {15, 15, false}, {30, 15, false},
	} {
		if got := isLimitRaised(test.before, test.now); got != test.want {
			t.Errorf("isLimitRaised(%d, %d) = %v", test.before, test.now, got)
		}
	}
}
