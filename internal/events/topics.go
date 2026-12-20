package events

import (
	"regexp"
	"strings"

	p "qingbook/internal/platform"
)

const (
	RecommendationGroup = "qs-recommendation"
	RecommendationTopic = "qs.recommendation.v1"
	SearchGroup         = "qs-search-indexer"
)

var topicPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,249}$`)

func ValidTopic(name string) bool {
	return topicPattern.MatchString(name) && name != "." && name != ".." && !strings.HasPrefix(name, "__")
}

// SplitTopics keeps actor preferences off the shared event stream. Use an
// allowlist in both directions: a new chat field must never enter ranking.
func SplitTopics(batch []p.Event) (shared, ranking []p.Event) {
	for i, e := range batch {
		if e.Kind != "post.changed" && e.Kind != "post.engaged" && e.Kind != "post.feedback" {
			if shared != nil {
				shared = append(shared, e)
			}
			continue
		}
		if shared == nil {
			shared = make([]p.Event, i, len(batch))
			copy(shared, batch[:i])
		}
		ref := p.Event{
			Kind: e.Kind, ID: e.ID, Schema: e.Schema, Key: e.Key, Version: e.Version,
			Time: e.Time, Trace: e.Trace, Parent: e.Parent,
		}
		if e.Kind == "post.changed" {
			shared = append(shared, ref)
		}
		if e.Kind == "post.feedback" {
			ref.Actor, ref.Change, ref.Revision = e.Actor, e.Change, e.Revision
			ranking = append(ranking, ref)
		} else if e.Post != nil {
			ref.Revision, ref.Post = e.Revision, e.Post
			if e.Change == "interaction" && e.Post.Active {
				ref.Actor, ref.Change = e.Actor, e.Change
			}
			ranking = append(ranking, ref)
		}
	}
	if shared == nil {
		shared = batch
	}
	return shared, ranking
}
