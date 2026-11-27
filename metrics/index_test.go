package metrics

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// TestIndexForgetsDeletedSeries checks that every way of deleting a series also drops
// it from the index, which otherwise keeps a copy of its labels forever.
func TestIndexForgetsDeletedSeries(t *testing.T) {
	labels := map[string]string{"key": "a", "other": "x"}
	for name, del := range map[string]func(GaugeMetric){
		"Delete":             func(m GaugeMetric) { m.Delete(labels) },
		"DeleteByKey":        func(m GaugeMetric) { m.DeleteByKey(map[string]string{"key": "a"}) },
		"DeletePartialMatch": func(m GaugeMetric) { m.DeletePartialMatch(map[string]string{"other": "x"}) },
		"Reset":              func(m GaugeMetric) { m.Reset() },
		"ReplaceAll":         func(m GaugeMetric) { m.ReplaceAll() },
	} {
		t.Run(name, func(t *testing.T) {
			g := NewPrometheusGauge(prometheus.NewRegistry(), prometheus.GaugeOpts{Name: "test", Help: "test"}, []Label{{Name: "key", Key: true}, {Name: "other"}}, Alpha)
			g.Set(1, labels)
			del(g)
			if n := len(g.(*PrometheusGauge).index.series); n != 0 {
				t.Fatalf("index has %d keys after %s, want 0", n, name)
			}
		})
	}
}

func newTestGauge(t testing.TB) (GaugeMetric, *prometheus.Registry) {
	r := prometheus.NewRegistry()
	g := NewPrometheusGauge(r, prometheus.GaugeOpts{Name: "test", Help: "test"},
		[]Label{{Name: "ns", Key: true}, {Name: "name", Key: true}, {Name: "phase"}}, Alpha)
	return g, r
}

// vecLabels returns the label sets of the gauge's series, as join would encode them.
func vecLabels(t testing.TB, r *prometheus.Registry) map[string]bool {
	t.Helper()
	mfs, err := r.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			l := map[string]string{}
			for _, lp := range m.GetLabel() {
				l[lp.GetName()] = lp.GetValue()
			}
			out[string(join(nil, []string{"ns", "name", "phase"}, l))] = true
		}
	}
	return out
}

// mustMatchVec fails unless the index holds exactly the vec's series. A series in the vec
// but not the index is one no DeleteByKey or ReplaceAll would ever delete.
func mustMatchVec(t testing.TB, g GaugeMetric, r *prometheus.Registry) {
	t.Helper()
	idx := map[string]bool{}
	for _, series := range g.(*PrometheusGauge).index.series {
		for all := range series {
			idx[all] = true
		}
	}
	vec := vecLabels(t, r)
	for all := range vec {
		if !idx[all] {
			t.Errorf("series %q is in the vec but not the index", all)
		}
	}
	for all := range idx {
		if !vec[all] {
			t.Errorf("series %q is in the index but not the vec", all)
		}
	}
}

// TestDeleteRejectedKeepsIndex checks that a Delete the client rejects, because the labels
// don't match the metric's dimensions, leaves the series in the index so DeleteByKey can
// still delete it.
func TestDeleteRejectedKeepsIndex(t *testing.T) {
	for name, bad := range map[string]map[string]string{
		"missing dimension": {"ns": "a", "name": "x"},
		"extra dimension":   {"ns": "a", "name": "x", "phase": "p", "extra": "e"},
		"wrong value":       {"ns": "a", "name": "x", "phase": "other"},
	} {
		t.Run(name, func(t *testing.T) {
			g, r := newTestGauge(t)
			g.Set(1, map[string]string{"ns": "a", "name": "x", "phase": "p"})
			g.Delete(bad)
			mustMatchVec(t, g, r)
			g.DeleteByKey(map[string]string{"ns": "a", "name": "x"})
			if n := len(vecLabels(t, r)); n != 0 {
				t.Fatalf("%d series left after DeleteByKey, want 0", n)
			}
			mustMatchVec(t, g, r)
		})
	}
}

// TestReplacePanicKeepsIndex checks that a ReplaceByKey or ReplaceAll that panics on a
// sample leaves the index holding every series in the vec: those it already had, and any
// it set before the panic.
func TestReplacePanicKeepsIndex(t *testing.T) {
	key := map[string]string{"ns": "a", "name": "x"}
	good := Sample{Value: 1, Labels: map[string]string{"ns": "a", "name": "x", "phase": "new"}}
	for name, bad := range map[string]map[string]string{
		"key mismatch":      {"ns": "a", "name": "other", "phase": "p"},
		"missing dimension": {"ns": "a", "name": "x"},
		"extra dimension":   {"ns": "a", "name": "x", "phase": "p", "extra": "e"},
		"invalid UTF-8":     {"ns": "a", "name": "x", "phase": "\xff"},
	} {
		for op, replace := range map[string]func(GaugeMetric, ...Sample){
			"ReplaceByKey": func(g GaugeMetric, s ...Sample) { g.ReplaceByKey(key, s...) },
			"ReplaceAll":   func(g GaugeMetric, s ...Sample) { g.ReplaceAll(s...) },
		} {
			if op == "ReplaceAll" && name == "key mismatch" {
				continue // ReplaceAll takes samples of any key
			}
			t.Run(op+"/"+name, func(t *testing.T) {
				g, r := newTestGauge(t)
				g.Set(1, map[string]string{"ns": "a", "name": "x", "phase": "old"})
				func() {
					defer func() {
						if recover() == nil {
							t.Fatal("want a panic")
						}
					}()
					replace(g, good, Sample{Value: 2, Labels: bad})
				}()
				mustMatchVec(t, g, r)
				// Only invalid UTF-8 gets past the checks made before the first set; any
				// other bad sample must leave the vec as it was.
				if want := name == "invalid UTF-8"; vecLabels(t, r)[string(join(nil, []string{"ns", "name", "phase"}, good.Labels))] != want {
					t.Errorf("good sample set = %v, want %v", !want, want)
				}
				g.ReplaceAll()
				if n := len(vecLabels(t, r)); n != 0 {
					t.Fatalf("%d series left after ReplaceAll(), want 0", n)
				}
			})
		}
	}
}

func TestAsKey(t *testing.T) {
	l := Label{Name: "controller"}
	if k := l.AsKey(); !k.Key || k.Name != l.Name || l.Key {
		t.Fatalf("AsKey() = %+v from %+v, want a Key copy that leaves the original unchanged", k, l)
	}
}

// TestIndexConcurrent runs Set, ReplaceByKey, DeleteByKey and Delete on one gauge from
// several goroutines, mixing series the index has with new ones, and then checks that the
// index holds exactly the vec's series. Run it with -race.
func TestIndexConcurrent(t *testing.T) {
	g, r := newTestGauge(t)
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 0))
			for range 2000 {
				ns, name, phase := "ns", fmt.Sprint("obj-", rng.IntN(8)), fmt.Sprint("p", rng.IntN(3))
				key := map[string]string{"ns": ns, "name": name}
				switch rng.IntN(5) {
				case 0, 1:
					g.Set(1, map[string]string{"ns": ns, "name": name, "phase": phase})
				case 2:
					g.ReplaceByKey(key, Sample{Value: 2, Labels: map[string]string{"ns": ns, "name": name, "phase": phase}})
				case 3:
					g.DeleteByKey(key)
				case 4:
					g.Delete(map[string]string{"ns": ns, "name": name, "phase": phase})
				}
			}
		}()
	}
	wg.Wait()
	mustMatchVec(t, g, r)
}
