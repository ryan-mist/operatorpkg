package metrics

import (
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
)

// keyIndex records the label sets a metric has emitted, grouped by the values of its
// Key dimensions, so that DeleteByKey can delete a key's series directly. A metric
// without Key dimensions has no index.
type keyIndex struct {
	keys, names []string
	// mu orders each change to the vec with the index update for it. Without it, a
	// DeleteByKey racing an emit could forget the label set before the emit creates its
	// series, leaving a series no DeleteByKey would find. An emit for a series the index
	// already has changes nothing in the index, so it only takes the read lock: that still
	// keeps out every delete, and lets emits of existing series run in parallel.
	mu sync.RWMutex
	// series maps the Key values, then all the values, to the labels emitted with them.
	series map[string]map[string]prometheus.Labels
}

func newKeyIndex(labels []Label) *keyIndex {
	k := &keyIndex{series: map[string]map[string]prometheus.Labels{}}
	for _, l := range labels {
		k.names = append(k.names, l.Name)
		if l.Key {
			k.keys = append(k.keys, l.Name)
		}
	}
	if len(k.keys) == 0 {
		return nil
	}
	return k
}

// join appends the values of names in labels to buf, each followed by a separator so
// that ("ab", "c") and ("a", "bc") differ.
func join(buf []byte, names []string, labels map[string]string) []byte {
	for _, name := range names {
		buf = append(buf, labels[name]...)
		buf = append(buf, model.SeparatorByte)
	}
	return buf
}

// emit runs f, which creates or updates the series for labels, and records labels.
func (k *keyIndex) emit(labels map[string]string, f func()) {
	if k == nil {
		f()
		return
	}
	if k.emitExisting(labels, f) {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	f()
	k.record(labels)
}

// emitExisting runs f under the read lock if the index already has labels, and reports
// whether it did. The read lock keeps out deletes between the check and f, so the
// series f updates stays indexed.
func (k *keyIndex) emitExisting(labels map[string]string, f func()) bool {
	k.mu.RLock()
	defer k.mu.RUnlock()
	var kb, lb [256]byte
	if _, ok := k.series[string(join(kb[:0], k.keys, labels))][string(join(lb[:0], k.names, labels))]; !ok {
		return false
	}
	f()
	return true
}

// delete runs f, which deletes the series for labels, and forgets labels if f deleted a
// series. The client rejects a label set that doesn't match the metric's dimensions; the
// series it was meant to delete is then still there, so the index keeps it.
func (k *keyIndex) delete(labels map[string]string, f func() bool) {
	if k == nil {
		f()
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if !f() {
		return
	}
	var kb, lb [256]byte
	key, all := join(kb[:0], k.keys, labels), join(lb[:0], k.names, labels)
	delete(k.series[string(key)], string(all))
	if len(k.series[string(key)]) == 0 {
		delete(k.series, string(key))
	}
}

// deleteByKey calls del for every label set emitted with key, which must give exactly
// the Key dimensions, and forgets them.
func (k *keyIndex) deleteByKey(key map[string]string, del func(prometheus.Labels) bool) {
	k.mustBeKey(key)
	k.mu.Lock()
	defer k.mu.Unlock()
	var kb [256]byte
	b := join(kb[:0], k.keys, key)
	for _, l := range k.series[string(b)] {
		del(l)
	}
	delete(k.series, string(b))
}

// replace calls set for each of series, which must all have the Key values in key,
// then del for every other label set emitted with key, and records series as key's
// label sets. Setting before deleting means a scrape never finds key without a series.
// Every sample is checked before the first set, and a set that panics anyway (e.g. on
// invalid UTF-8) records the samples already set, so the index never loses a series
// that is in the vec.
func (k *keyIndex) replace(key map[string]string, series []Sample, set func(Sample), del func(prometheus.Labels) bool) {
	k.mustBeKey(key)
	var kb, sb [256]byte
	b := join(kb[:0], k.keys, key)
	for _, s := range series {
		k.mustBeLabels("ReplaceByKey", s.Labels)
		if string(join(sb[:0], k.keys, s.Labels)) != string(b) {
			panic(fmt.Sprintf("ReplaceByKey series %v doesn't have the Key values %v", s.Labels, key))
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	old := k.series[string(b)]
	next := make(map[string]prometheus.Labels, len(series))
	k.setAll(series, set, func(s Sample, all []byte) {
		if l, ok := old[string(all)]; ok {
			next[string(all)] = l
		} else if _, ok := next[string(all)]; !ok {
			next[string(all)] = maps.Clone(s.Labels)
		}
	})
	for all, l := range old {
		if _, ok := next[all]; !ok {
			del(l)
		}
	}
	if len(next) > 0 {
		k.series[string(b)] = next
	} else {
		delete(k.series, string(b))
	}
}

// replaceAll calls set for each of series, then del for every other label set the
// metric has emitted, including those of keys absent from series, and records series as
// the metric's label sets. Setting before deleting means a scrape never finds a key that
// is in series without a series. Like replace, it checks every sample first and keeps
// the index complete if a set panics.
func (k *keyIndex) replaceAll(series []Sample, set func(Sample), del func(prometheus.Labels) bool) {
	if k == nil {
		panic("ReplaceAll needs a metric with Key labels")
	}
	for _, s := range series {
		k.mustBeLabels("ReplaceAll", s.Labels)
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	var kb [256]byte
	next := map[string]map[string]prometheus.Labels{}
	k.setAll(series, set, func(s Sample, all []byte) {
		key := join(kb[:0], k.keys, s.Labels)
		if _, ok := next[string(key)][string(all)]; ok {
			return
		}
		l, ok := k.series[string(key)][string(all)]
		if !ok {
			l = maps.Clone(s.Labels)
		}
		if next[string(key)] == nil {
			next[string(key)] = map[string]prometheus.Labels{}
		}
		next[string(key)][string(all)] = l
	})
	for key, old := range k.series {
		for all, l := range old {
			if _, ok := next[key][all]; !ok {
				del(l)
			}
		}
	}
	k.series = next
}

// setAll calls set and then keep for each of series, in order. If a set panics, the
// samples already set are recorded in the index, alongside everything it already
// holds, before the panic continues: their series exist in the vec, so dropping them
// would leave series no delete could find. Must be called with mu held.
func (k *keyIndex) setAll(series []Sample, set func(Sample), keep func(s Sample, all []byte)) {
	var lb [256]byte
	done := 0
	defer func() {
		if r := recover(); r != nil {
			for _, s := range series[:done] {
				k.record(s.Labels)
			}
			panic(r)
		}
	}()
	for _, s := range series {
		set(s)
		done++
		keep(s, join(lb[:0], k.names, s.Labels))
	}
}

// record adds labels to the index if they aren't in it. Must be called with mu held.
func (k *keyIndex) record(labels map[string]string) {
	var kb, lb [256]byte
	key, all := join(kb[:0], k.keys, labels), join(lb[:0], k.names, labels)
	if _, ok := k.series[string(key)][string(all)]; ok {
		return
	}
	if k.series[string(key)] == nil {
		k.series[string(key)] = map[string]prometheus.Labels{}
	}
	k.series[string(key)][string(all)] = maps.Clone(labels)
}

// mustBeLabels panics if labels doesn't name exactly the metric's dimensions, as the
// client would on set. Checking up front means a replace with a bad sample sets nothing.
func (k *keyIndex) mustBeLabels(op string, labels map[string]string) {
	if len(labels) != len(k.names) || slices.ContainsFunc(k.names, func(name string) bool { _, ok := labels[name]; return !ok }) {
		panic(fmt.Sprintf("%s series %v must give exactly the metric's labels %v", op, labels, k.names))
	}
}

func (k *keyIndex) mustBeKey(key map[string]string) {
	if k == nil || len(key) != len(k.keys) || slices.ContainsFunc(k.keys, func(name string) bool { _, ok := key[name]; return !ok }) {
		panic(fmt.Sprintf("%v must give exactly the metric's Key labels", key))
	}
}

// deletePartialMatch runs f, the client's DeletePartialMatch, and forgets the label sets
// it deleted.
func (k *keyIndex) deletePartialMatch(partial map[string]string, f func()) {
	if k == nil {
		f()
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	f()
	for key, series := range k.series {
		maps.DeleteFunc(series, func(_ string, l prometheus.Labels) bool {
			for name, v := range partial {
				if lv, ok := l[name]; !ok || lv != v {
					return false
				}
			}
			return true
		})
		if len(series) == 0 {
			delete(k.series, key)
		}
	}
}

func (k *keyIndex) reset(f func()) {
	if k == nil {
		f()
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	f()
	clear(k.series)
}
