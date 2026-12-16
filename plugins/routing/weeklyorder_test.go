package routing

import (
	"slices"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
)

// Provider and model names follow the production routing export
// (ai-terminal-config/bifrost/routing-export.json).
const (
	wkTC   = schemas.ModelProvider("teamclaude-canary")
	wkXD   = schemas.ModelProvider("chatgpt-xdpnet")
	wkPE   = schemas.ModelProvider("chatgpt-pessoal")
	wkQwen = schemas.ModelProvider("qwen-kv-router")

	wkSonnet = "claude-sonnet-5-5"
	wkHaiku  = "claude-haiku-4-5"
	wkAstra  = "bifrost-chatgpt-gpt-6.2-astra"
	wkTerra  = "bifrost-chatgpt-gpt-6.1-terra"
	wkLuna   = "bifrost-chatgpt-gpt-6-luna"
	wkLocal  = "ai-server1-local"
)

var wkNow = time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

func wr(p schemas.ModelProvider, model string) weeklyRoute {
	return weeklyRoute{Provider: p, Model: model}
}

func headroomIn(d time.Duration) providerWeeklyQuota {
	return providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: wkNow.Add(d)}
}

var (
	wkExhausted = providerWeeklyQuota{State: weeklyQuotaExhausted}
	wkUnknown   = providerWeeklyQuota{State: weeklyQuotaUnknown}
)

func mediumChain() []weeklyRoute {
	return []weeklyRoute{
		wr(wkTC, wkSonnet), wr(wkXD, wkTerra), wr(wkPE, wkTerra), wr(wkQwen, wkLocal),
		wr(wkTC, wkHaiku), wr(wkXD, wkLuna), wr(wkPE, wkLuna),
	}
}

func groupChain(ps ...schemas.ModelProvider) []weeklyRoute {
	out := make([]weeklyRoute, 0, len(ps))
	for _, p := range ps {
		out = append(out, wr(p, wkTerra))
	}
	return out
}

func TestOrderByWeeklyReset(t *testing.T) {
	cases := []struct {
		name        string
		chain       []weeklyRoute
		quotas      map[schemas.ModelProvider]providerWeeklyQuota
		tie         time.Duration
		want        []weeklyRoute
		wantChanged bool
		wantOrder   string
		wantReason  string
	}{
		{
			name:  "medium: soonest reset first, qwen and repeats keep their slots",
			chain: mediumChain(),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkXD: headroomIn(24 * time.Hour), wkTC: headroomIn(48 * time.Hour), wkPE: headroomIn(72 * time.Hour),
			},
			tie: time.Hour,
			want: []weeklyRoute{
				wr(wkXD, wkTerra), wr(wkTC, wkSonnet), wr(wkPE, wkTerra), wr(wkQwen, wkLocal),
				wr(wkTC, wkHaiku), wr(wkXD, wkLuna), wr(wkPE, wkLuna),
			},
			wantChanged: true,
			wantOrder:   "chatgpt-xdpnet > teamclaude-canary > chatgpt-pessoal",
		},
		{
			name: "qwen-code: qwen slot 0 fixed, tc/sonnet repeat untouched",
			chain: []weeklyRoute{
				wr(wkQwen, wkLocal), wr(wkXD, wkLuna), wr(wkPE, wkLuna), wr(wkTC, wkHaiku), wr(wkTC, wkSonnet),
			},
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkPE: headroomIn(24 * time.Hour), wkXD: headroomIn(48 * time.Hour), wkTC: headroomIn(72 * time.Hour),
			},
			tie: time.Hour,
			want: []weeklyRoute{
				wr(wkQwen, wkLocal), wr(wkPE, wkLuna), wr(wkXD, wkLuna), wr(wkTC, wkHaiku), wr(wkTC, wkSonnet),
			},
			wantChanged: true,
			wantOrder:   "chatgpt-pessoal > chatgpt-xdpnet > teamclaude-canary",
		},
		{
			name:  "unknown member keeps the static order",
			chain: mediumChain(),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkXD: headroomIn(24 * time.Hour), wkTC: headroomIn(48 * time.Hour), wkPE: wkUnknown,
			},
			tie:        time.Hour,
			want:       mediumChain(),
			wantOrder:  "teamclaude-canary > chatgpt-xdpnet > chatgpt-pessoal",
			wantReason: "unknown chatgpt-pessoal",
		},
		{
			name:  "first unknown in slot order is reported",
			chain: groupChain(wkTC, wkXD, wkPE),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(time.Hour), wkXD: wkUnknown, wkPE: wkUnknown,
			},
			tie:        time.Hour,
			want:       groupChain(wkTC, wkXD, wkPE),
			wantOrder:  "teamclaude-canary > chatgpt-xdpnet > chatgpt-pessoal",
			wantReason: "unknown chatgpt-xdpnet",
		},
		{
			name:  "tc exhausted goes last",
			chain: groupChain(wkTC, wkXD, wkPE),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: wkExhausted, wkXD: headroomIn(48 * time.Hour), wkPE: headroomIn(24 * time.Hour),
			},
			tie:         time.Hour,
			want:        groupChain(wkPE, wkXD, wkTC),
			wantChanged: true,
			wantOrder:   "chatgpt-pessoal > chatgpt-xdpnet > teamclaude-canary (exhausted)",
		},
		{
			name:  "all exhausted keeps the static order",
			chain: groupChain(wkTC, wkXD, wkPE),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: wkExhausted, wkXD: wkExhausted, wkPE: wkExhausted,
			},
			tie:       time.Hour,
			want:      groupChain(wkTC, wkXD, wkPE),
			wantOrder: "teamclaude-canary (exhausted) > chatgpt-xdpnet (exhausted) > chatgpt-pessoal (exhausted)",
		},
		{
			name:  "ties within the window keep static order",
			chain: groupChain(wkTC, wkXD, wkPE),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(24*time.Hour + 30*time.Minute), wkXD: headroomIn(24 * time.Hour), wkPE: headroomIn(72 * time.Hour),
			},
			tie:       time.Hour,
			want:      groupChain(wkTC, wkXD, wkPE),
			wantOrder: "teamclaude-canary > chatgpt-xdpnet > chatgpt-pessoal",
		},
		{
			name:  "chained ties, static tc xd pe",
			chain: groupChain(wkTC, wkXD, wkPE),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(0), wkXD: headroomIn(50 * time.Minute), wkPE: headroomIn(100 * time.Minute),
			},
			tie:       60 * time.Minute,
			want:      groupChain(wkTC, wkXD, wkPE),
			wantOrder: "teamclaude-canary > chatgpt-xdpnet > chatgpt-pessoal",
		},
		{
			name:  "chained ties, static pe xd tc",
			chain: groupChain(wkPE, wkXD, wkTC),
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(0), wkXD: headroomIn(50 * time.Minute), wkPE: headroomIn(100 * time.Minute),
			},
			tie:         60 * time.Minute,
			want:        groupChain(wkXD, wkTC, wkPE),
			wantChanged: true,
			wantOrder:   "chatgpt-xdpnet > teamclaude-canary > chatgpt-pessoal",
		},
		{
			name:  "gpt-deep: pe soonest, later repeats untouched",
			chain: []weeklyRoute{wr(wkXD, wkAstra), wr(wkPE, wkAstra), wr(wkXD, wkTerra), wr(wkPE, wkTerra)},
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(time.Hour), wkXD: headroomIn(48 * time.Hour), wkPE: headroomIn(24 * time.Hour),
			},
			tie:         time.Hour,
			want:        []weeklyRoute{wr(wkPE, wkAstra), wr(wkXD, wkAstra), wr(wkXD, wkTerra), wr(wkPE, wkTerra)},
			wantChanged: true,
			wantOrder:   "chatgpt-pessoal > chatgpt-xdpnet",
		},
		{
			name:  "group of 1 is unchanged",
			chain: []weeklyRoute{wr(wkQwen, wkLocal), wr(wkTC, wkSonnet), wr(wkTC, wkHaiku)},
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(time.Hour), wkXD: headroomIn(0), wkPE: headroomIn(0),
			},
			tie:  time.Hour,
			want: []weeklyRoute{wr(wkQwen, wkLocal), wr(wkTC, wkSonnet), wr(wkTC, wkHaiku)},
		},
		{
			name:   "nil quotas is unchanged",
			chain:  mediumChain(),
			quotas: nil,
			tie:    time.Hour,
			want:   mediumChain(),
		},
		{
			name: "KeyID travels with its route",
			chain: []weeklyRoute{
				{Provider: wkTC, Model: wkSonnet, KeyID: "tc-key"},
				{Provider: wkXD, Model: wkTerra, KeyID: "xd-key"},
			},
			quotas: map[schemas.ModelProvider]providerWeeklyQuota{
				wkTC: headroomIn(48 * time.Hour), wkXD: headroomIn(24 * time.Hour),
			},
			tie: time.Hour,
			want: []weeklyRoute{
				{Provider: wkXD, Model: wkTerra, KeyID: "xd-key"},
				{Provider: wkTC, Model: wkSonnet, KeyID: "tc-key"},
			},
			wantChanged: true,
			wantOrder:   "chatgpt-xdpnet > teamclaude-canary",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := slices.Clone(tc.chain)
			got, changed, order, reason := orderByWeeklyReset(tc.chain, tc.quotas, tc.tie)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.wantChanged, changed)
			assert.Equal(t, tc.wantOrder, order)
			assert.Equal(t, tc.wantReason, reason)
			assert.Equal(t, input, tc.chain, "input slice must not be mutated")
		})
	}
}

func TestOrderByWeeklyResetReturnsSameSliceWhenUnchanged(t *testing.T) {
	chain := mediumChain()
	got, changed, _, _ := orderByWeeklyReset(chain, nil, time.Hour)
	assert.False(t, changed)
	assert.Same(t, &chain[0], &got[0])

	got, changed, _, reason := orderByWeeklyReset(chain, map[schemas.ModelProvider]providerWeeklyQuota{
		wkTC: wkUnknown, wkXD: headroomIn(0),
	}, time.Hour)
	assert.False(t, changed)
	assert.Equal(t, "unknown teamclaude-canary", reason)
	assert.Same(t, &chain[0], &got[0])
}

func TestOrderByWeeklyResetReordersIntoNewSlice(t *testing.T) {
	chain := mediumChain()
	got, changed, _, _ := orderByWeeklyReset(chain, map[schemas.ModelProvider]providerWeeklyQuota{
		wkXD: headroomIn(24 * time.Hour), wkTC: headroomIn(48 * time.Hour), wkPE: headroomIn(72 * time.Hour),
	}, time.Hour)
	assert.True(t, changed)
	assert.NotSame(t, &chain[0], &got[0])
	assert.Equal(t, wr(wkTC, wkSonnet), chain[0])
}

func BenchmarkOrderByWeeklyReset(b *testing.B) {
	chain := mediumChain()
	quotas := map[schemas.ModelProvider]providerWeeklyQuota{
		wkXD: headroomIn(24 * time.Hour), wkTC: headroomIn(48 * time.Hour), wkPE: headroomIn(72 * time.Hour),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _, _ = orderByWeeklyReset(chain, quotas, time.Hour)
	}
}
