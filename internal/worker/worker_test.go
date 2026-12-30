package worker

import (
	"testing"
	"time"
)

func TestCalculateBackoff(t *testing.T){
	tests := []struct{
		name string
		attempts int
		want time.Duration
	}{
		{
			name: "attempt 1",
			attempts: 1,
			want: 2 * time.Second,
		},
		{
			name:     "attempt 2",
			attempts: 2,
			want:     4 * time.Second,
		},
		{
			name:     "attempt 3",
			attempts: 3,
			want:     8 * time.Second,
		},
		{
			name:     "attempt 4",
			attempts: 4,
			want:     16 * time.Second,
		},
	}

	for _, tc := range tests{
		t.Run(tc.name, func(t *testing.T) {
			got := calculateBackoff(tc.attempts)
			if got != tc.want{
				t.Errorf("calculateBackoff(%d) = %v, want %v", tc.attempts, got, tc.want)
			}
		})
	}
	
}
