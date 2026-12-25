package config

import (
	"fmt"
	"sort"
	"testing"
)

type zEntry struct {
	member string
	score  float64
}

// applyZRemRangeByRank mirrors Redis t_zset.c ZREMRANGEBYRANK semantics:
// entries are ordered ascending by score (ties by member lexicographically).
func applyZRemRangeByRank(entries []zEntry, start, stop int64) []zEntry {
	sorted := make([]zEntry, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].score != sorted[j].score {
			return sorted[i].score < sorted[j].score
		}
		return sorted[i].member < sorted[j].member
	})

	llen := int64(len(sorted))
	if start < 0 {
		start = llen + start
	}
	if stop < 0 {
		stop = llen + stop
	}
	if start < 0 {
		start = 0
	}
	if start > stop || start >= llen {
		return sorted
	}
	if stop >= llen {
		stop = llen - 1
	}

	out := make([]zEntry, 0, llen-(stop-start+1))
	out = append(out, sorted[:start]...)
	out = append(out, sorted[stop+1:]...)
	return out
}

func TestLeaderboardTrimRangeRetainsTop100(t *testing.T) {
	start, stop := leaderboardTrimRange(MaxLeaderboardEntries)
	if start != 0 || stop != -101 {
		t.Fatalf("expected trim range (0, -101), got (%d, %d)", start, stop)
	}

	cases := []int{1, 50, 100, 101, 125, 250}
	for _, n := range cases {
		t.Run(fmt.Sprintf("entries_%d", n), func(t *testing.T) {
			entries := make([]zEntry, 0, n)
			// Insert in reverse/mixed order so tests verify score ordering
			for i := n; i >= 1; i-- {
				entries = append(entries, zEntry{
					member: fmt.Sprintf("team-%03d", i),
					score:  float64(i * 10),
				})
			}

			retained := applyZRemRangeByRank(entries, start, stop)

			expectedLen := n
			if expectedLen > 100 {
				expectedLen = 100
			}
			if len(retained) != expectedLen {
				t.Fatalf("expected %d retained entries, got %d", expectedLen, len(retained))
			}

			// Verify lowest retained score matches the expected top-N cutoff
			minExpectedScore := float64(10)
			if n > 100 {
				minExpectedScore = float64((n - 99) * 10)
			}
			if retained[0].score != minExpectedScore {
				t.Fatalf("expected lowest retained score %.0f, got %.0f", minExpectedScore, retained[0].score)
			}
			maxExpectedScore := float64(n * 10)
			if retained[len(retained)-1].score != maxExpectedScore {
				t.Fatalf("expected highest retained score %.0f, got %.0f", maxExpectedScore, retained[len(retained)-1].score)
			}
		})
	}
}
