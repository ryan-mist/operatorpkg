package metrics

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// BenchmarkGaugeSetParallel measures Set from many goroutines, with and without Key
// labels. A keyed gauge takes its index mutex on every Set, where the client vec takes a
// read lock for a series that exists, so this is where keying costs throughput. "spread"
// cycles through 1000 objects' series; "hot" sets one series. Run with -cpu 1,4,16 to see
// how each scales.
func BenchmarkGaugeSetParallel(b *testing.B) {
	const objects = 1000
	labelSets := make([]map[string]string, objects)
	for i := range labelSets {
		labelSets[i] = map[string]string{"namespace": "default", "name": fmt.Sprintf("obj-%d", i), "type": "Ready"}
	}
	for _, keyed := range []bool{false, true} {
		for _, hot := range []bool{false, true} {
			b.Run(fmt.Sprintf("keyed=%t/%s", keyed, map[bool]string{false: "spread", true: "hot"}[hot]), func(b *testing.B) {
				g := NewPrometheusGauge(prometheus.NewRegistry(), prometheus.GaugeOpts{Name: "bench", Help: "bench"},
					[]Label{{Name: "namespace", Key: keyed}, {Name: "name", Key: keyed}, {Name: "type"}}, Alpha)
				for _, l := range labelSets {
					g.Set(0, l) // every series exists before timing, as in steady state
				}
				var next atomic.Int64
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					i := int(next.Add(1)) * 7919
					for pb.Next() {
						l := labelSets[0]
						if !hot {
							l = labelSets[i%objects]
							i++
						}
						g.Set(1, l)
					}
				})
			})
		}
	}
}
