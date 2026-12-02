package queue

import (
	"testing"
	"time"
)

func TestProcessMetrics(t *testing.T) {
	originalMin, originalMax, originalInterval := minT, maxT, metricsTickerTime
	t.Cleanup(func() {
		minT, maxT, metricsTickerTime = originalMin, originalMax, originalInterval
	})

	minT, maxT = 1, 1
	metricsTickerTime = 50 * time.Millisecond

	processMetrics()
}
