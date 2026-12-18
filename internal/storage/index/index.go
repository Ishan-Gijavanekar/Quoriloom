package index

import "sort"

type Entry struct {
	Offset   uint64
	Position int64
}

type Sparse []Entry

func (s Sparse) Floor(target uint64) (Entry, bool) {
	i := sort.Search(len(s), func(i int) bool {
		return s[i].Offset > target
	}) - 1
	if i < 0 {
		return Entry{}, false
	}
	return s[i], true
}
