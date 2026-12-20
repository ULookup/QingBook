package recommendation

import (
	"cmp"
	"math"
	"slices"
	"time"

	recommendationpb "qingbook/internal/services/recommendation/proto"
)

type scoredPost struct {
	post    *Feature
	score   float64
	explore bool
}

// The pool is ordered by creation time and post ID. Signals from inactive,
// hidden or out-of-pool posts cannot contribute to author affinity.
func rank(pool []Feature, preferences []Preference, now int64) []*recommendationpb.Candidate {
	day := (24 * time.Hour).Milliseconds()
	prefs := make(map[string]Preference, len(preferences))
	for _, x := range preferences {
		prefs[x.PostID] = x
	}
	affinity := map[string]float64{}
	for _, post := range pool {
		x := prefs[post.PostID]
		if x.Hidden {
			continue
		}
		// Likes and favorites from a previous public period no longer count
		// after the post leaves the public feed and is later republished.
		if x.Revision < post.PublicSince && (x.Liked || x.Favorited) {
			x.Liked, x.Favorited = false, false
			prefs[post.PostID] = x
		}
		if x.Liked {
			affinity[post.Author]++
		}
		if x.Favorited {
			affinity[post.Author] += 2
		}
		if x.OpenedAt > 0 && x.OpenedAt > now-7*day {
			affinity[post.Author] += 0.5
		}
	}

	ranked := make([]scoredPost, 0, len(pool))
	var hidden []*recommendationpb.Candidate
	for i := range pool {
		post := &pool[i]
		x := prefs[post.PostID]
		if x.Hidden {
			// Space applies live exclusions, including an undo still in transit.
			// Keep these references at the end without using them as signals.
			hidden = append(hidden, &recommendationpb.Candidate{PostId: post.PostID, Version: post.Version})
			continue
		}
		heat := math.Log1p(float64(post.LikeCount) + 2*float64(post.CommentCount))
		// Compare in log space so even old posts retain their relative order.
		// One day halves the weight, a recent impression quarters it.
		score := math.Log2(1+heat+math.Log1p(affinity[post.Author])) - float64(max(0, now-post.CreatedAt))/float64(day)
		if x.SeenAt > 0 && x.SeenAt > now-day {
			score -= 2
		}
		ranked = append(ranked, scoredPost{post, score, heat == 0 && x.SeenAt == 0 && !x.Liked && !x.Favorited})
	}
	slices.SortStableFunc(ranked, func(a, b scoredPost) int { return cmp.Compare(b.score, a.score) })

	// Avoid consecutive posts by one author when possible. Every fifth
	// position gives an unseen, unengaged post a chance to gather signals.
	out := make([]*recommendationpb.Candidate, 0, len(pool))
	last := ""
	for len(ranked) != 0 {
		pick := -1
		explore := (len(out)+1)%5 == 0
		for i, candidate := range ranked {
			if candidate.post.Author == last {
				continue
			}
			if pick < 0 {
				pick = i
			}
			if !explore || candidate.explore {
				pick = i
				break
			}
		}
		pick = max(pick, 0)
		post := ranked[pick].post
		reason := "recent"
		switch {
		case explore && ranked[pick].explore:
			reason = "explore"
		case affinity[post.Author] > 0:
			reason = "author_interaction"
		case post.LikeCount > 0 || post.CommentCount > 0:
			reason = "popular"
		}
		out = append(out, &recommendationpb.Candidate{PostId: post.PostID, Version: post.Version, ReasonCode: reason})
		last = post.Author
		ranked = slices.Delete(ranked, pick, pick+1)
	}
	return append(out, hidden...)
}
