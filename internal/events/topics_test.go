package events

import (
	"slices"
	"testing"

	p "qingbook/internal/platform"
)

func TestSplitTopicsIsolatesRecommendation(t *testing.T) {
	chat := p.Event{Kind: "conversation.changed", CID: "chat", Reference: "mid", Seq: 3, Users: []string{"alice"}}
	feature := &p.PostFeatures{Active: true, Author: "artist", Favorited: true}
	post := p.Event{Kind: "post.changed", Key: "post", Version: 2, Revision: 5, Post: feature, Actor: "user", Users: []string{"owner"}, CID: "must-not-pass", Reference: "mid"}
	like := p.Event{Kind: "post.engaged", Key: "post", Version: 2, Revision: 6, Post: feature, Change: "interaction", Actor: "viewer"}
	hide := p.Event{Kind: "post.feedback", Key: "post", Revision: 1, Change: "not_interested", Actor: "viewer"}
	end := p.Event{Kind: "space.changed", Key: "post"}
	shared, rank := SplitTopics([]p.Event{chat, post, like, hide, end})
	if len(shared) != 3 || shared[0].CID != "chat" || shared[2].Kind != end.Kind || shared[1].Key != "post" ||
		shared[1].Version != 2 || shared[1].Actor != "" || shared[1].Revision != 0 || shared[1].Post != nil || len(shared[1].Users) != 0 {
		t.Fatalf("shared stream leaked or lost state: %+v", shared)
	}
	if len(rank) != 3 || rank[0].Post != feature || rank[1].Actor != "viewer" || rank[1].Revision != 6 || rank[2].Change != "not_interested" ||
		slices.ContainsFunc(rank, func(e p.Event) bool { return e.CID != "" || e.Reference != "" || len(e.Users) != 0 }) {
		t.Fatalf("cross-domain data in recommendation: %+v", rank)
	}
	shared, rank = SplitTopics([]p.Event{like, hide})
	if len(shared) != 0 || len(rank) != 2 {
		t.Fatal("private batch was broadcast")
	}
	shared, rank = SplitTopics([]p.Event{chat})
	if len(shared) != 1 || len(rank) != 0 {
		t.Fatal("chat routed to ranking")
	}
}
