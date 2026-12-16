package routing

import (
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// weeklyQuotaState is the weekly quota state of one provider, as seen by the routing plugin.
type weeklyQuotaState uint8

const (
	weeklyQuotaUnknown weeklyQuotaState = iota
	weeklyQuotaHeadroom
	weeklyQuotaExhausted
)

// providerWeeklyQuota is the weekly quota snapshot of one provider.
type providerWeeklyQuota struct {
	State   weeklyQuotaState
	ResetAt time.Time // meaningful only when State == weeklyQuotaHeadroom
}

// weeklyRoute is one entry of a routing chain ([primary] + fallbacks).
type weeklyRoute struct {
	Provider schemas.ModelProvider
	Model    string
	KeyID    string
}

// weeklyGroupInline is the number of group slots kept on the stack before append spills to the heap.
const weeklyGroupInline = 8

// orderByWeeklyReset reorders the "weekly group" of chain: the first occurrence of each provider
// that is a key of quotas. Group members only swap among the slots the group already occupies;
// every other slot keeps its route.
//
// Ordering (tiering): headroom members first; repeatedly take R = the earliest reset among the
// remaining headroom members and emit, in static (slot) order, every remaining headroom member
// whose reset is <= R+tie. Exhausted members follow in static order. If any member is unknown the
// static order is kept and staticReason names the first unknown provider. A group of fewer than 2
// members is left alone. The input slice is never mutated; when the order changes a new slice is
// returned, otherwise chain itself.
//
// order describes the resulting group ("p1 > p2 > p3", exhausted members suffixed with
// " (exhausted)"); it is empty when the group has fewer than 2 members.
func orderByWeeklyReset(chain []weeklyRoute, quotas map[schemas.ModelProvider]providerWeeklyQuota, tie time.Duration) (out []weeklyRoute, changed bool, order string, staticReason string) {
	if len(quotas) < 2 || len(chain) < 2 {
		return chain, false, "", ""
	}

	var slotBuf [weeklyGroupInline]int
	slots := slotBuf[:0]
	for i := range chain {
		p := chain[i].Provider
		if _, ok := quotas[p]; !ok {
			continue
		}
		seen := false
		for _, s := range slots {
			if chain[s].Provider == p {
				seen = true
				break
			}
		}
		if !seen {
			slots = append(slots, i)
		}
	}
	n := len(slots)
	if n < 2 {
		return chain, false, "", ""
	}

	var stateBuf [weeklyGroupInline]providerWeeklyQuota
	states := stateBuf[:0]
	for _, s := range slots {
		q := quotas[chain[s].Provider]
		if q.State != weeklyQuotaHeadroom && q.State != weeklyQuotaExhausted {
			return chain, false, weeklyGroupOrder(chain, slots, nil, nil), "unknown " + string(chain[s].Provider)
		}
		states = append(states, q)
	}

	// ordered[k] = index (into slots) of the member written to slots[k].
	var orderedBuf [weeklyGroupInline]int
	ordered := orderedBuf[:0]
	var takenBuf [weeklyGroupInline]bool
	taken := takenBuf[:0]
	for range n {
		taken = append(taken, false)
	}
	for {
		var earliest time.Time
		found := false
		for k := range n {
			if taken[k] || states[k].State != weeklyQuotaHeadroom {
				continue
			}
			if !found || states[k].ResetAt.Before(earliest) {
				earliest = states[k].ResetAt
				found = true
			}
		}
		if !found {
			break
		}
		limit := earliest.Add(tie)
		for k := range n {
			if taken[k] || states[k].State != weeklyQuotaHeadroom {
				continue
			}
			if !states[k].ResetAt.After(limit) {
				taken[k] = true
				ordered = append(ordered, k)
			}
		}
	}
	for k := range n {
		if states[k].State == weeklyQuotaExhausted {
			ordered = append(ordered, k)
		}
	}

	for k, m := range ordered {
		if m != k {
			changed = true
			break
		}
	}
	order = weeklyGroupOrder(chain, slots, ordered, states)
	if !changed {
		return chain, false, order, ""
	}

	out = make([]weeklyRoute, len(chain))
	copy(out, chain)
	for k, m := range ordered {
		out[slots[k]] = chain[slots[m]]
	}
	return out, true, order, ""
}

// weeklyGroupOrder renders the group as "p1 > p2 > p3". With ordered == nil it renders the static
// order; with states != nil exhausted members are suffixed with " (exhausted)".
func weeklyGroupOrder(chain []weeklyRoute, slots []int, ordered []int, states []providerWeeklyQuota) string {
	const sep = " > "
	const exhaustedSuffix = " (exhausted)"
	size := 0
	for _, s := range slots {
		size += len(chain[s].Provider) + len(sep) + len(exhaustedSuffix)
	}
	var b strings.Builder
	b.Grow(size)
	for k := range slots {
		m := k
		if ordered != nil {
			m = ordered[k]
		}
		if k > 0 {
			b.WriteString(sep)
		}
		b.WriteString(string(chain[slots[m]].Provider))
		if states != nil && states[m].State == weeklyQuotaExhausted {
			b.WriteString(exhaustedSuffix)
		}
	}
	return b.String()
}
