package group

import (
	"testing"

	p "qingbook/internal/platform"
	commonpb "qingbook/internal/rpc/proto"
	grouppb "qingbook/internal/services/group/proto"
)

func TestAIUsesOnlyGroupPolicyIncludingLegacyInstallations(t *testing.T) {
	s, _ := accessService(t, false)
	owner, admin, member := identity(t, "u-a"), identity(t, "u-b"), identity(t, "u-c")
	if err := s.DB.Model(&Member{}).Where(p.Fields{"cid": "g-a", "uid": "u-b"}).Update("member_role", "admin").Error; err != nil {
		t.Fatal(err)
	}
	if err := s.DB.Create(&[]AIPolicy{
		{CID: "g-a", UID: "u-b", Epoch: 2, Enabled: true, Version: 12},
		{CID: "g-a", UID: "u-c", Epoch: 3, Enabled: false, Version: 43},
	}).Error; err != nil {
		t.Fatal(err)
	}
	scope := &commonpb.Scope{ConversationId: "g-a", MembershipEpoch: 2}
	initial, err := s.GetGroupAI(admin, scope)
	if err != nil || !initial.CanManage || initial.GroupEnabled || initial.PersonalEnabled || initial.UsageNotice == "" {
		t.Fatalf("initial policy %v %v", initial, err)
	}
	cmd := &grouppb.AISetting{ConversationId: "g-a", MembershipEpoch: 2, OperationId: "activate", Enabled: true}
	for range 2 {
		enabled, err := s.SetGroupAI(admin, cmd)
		if err != nil || !enabled.GroupEnabled || enabled.GroupVersion != 1 {
			t.Fatalf("activate %v %v", enabled, err)
		}
	}
	current, err := s.GetGroupAI(member, &commonpb.Scope{ConversationId: "g-a", MembershipEpoch: 3})
	if err != nil || current.CanManage || !current.GroupEnabled || !current.PersonalEnabled || current.PersonalVersion != 1 {
		t.Fatalf("muted member should have read access %v %v", current, err)
	}
	if _, err := s.SetGroupAI(member, &grouppb.AISetting{ConversationId: "g-a", MembershipEpoch: 3, OperationId: "stop", ExpectedVersion: 1}); err != p.Forbidden {
		t.Fatalf("ordinary member changed policy: %v", err)
	}
	if _, err := s.SetMyGroupAI(member, &grouppb.AISetting{ConversationId: "g-a", MembershipEpoch: 3, OperationId: "toggle"}); err != p.Forbidden {
		t.Fatalf("legacy method accepted an opt-out: %v", err)
	}
	stop := &grouppb.AISetting{ConversationId: "g-a", MembershipEpoch: 1, OperationId: "stop"}
	if _, err := s.SetGroupAI(owner, stop); err != p.Conflict {
		t.Fatalf("stale version: %v", err)
	}
	stop.ExpectedVersion = 1
	disabled, err := s.SetGroupAI(owner, stop)
	if err != nil || disabled.GroupEnabled || disabled.PersonalEnabled || disabled.GroupVersion != 2 {
		t.Fatalf("deactivate %v %v", disabled, err)
	}
	if _, err := s.GetGroupAI(member, scope); err != p.Stale {
		t.Fatalf("accepted stale membership: %v", err)
	}
}
