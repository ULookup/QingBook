package tests

import (
	"bytes"
	"encoding/base64"
	"image"
	"image/png"
	"testing"

	"qingbook/internal/app"
)

func TestAvatarAndProfileBoundaries(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 8, 8))); err != nil {
		t.Fatal(err)
	}
	upload := obj{"data": buf.Bytes(), "content_type": "image/png"}
	a.expect("INVALID_ARGUMENT", "UploadAvatar", with(upload, obj{"content_type": "image/jpeg"}))
	a.expect("INVALID_ARGUMENT", "UploadAvatar", with(upload, obj{"data": []byte("not png")}))
	avatar := a.do("UploadAvatar", upload)
	input := with(avatar, obj{"nickname": "小黄", "fields": obj{"company": "company"}, "visibility": obj{"company": "private"}})
	b.expect("INVALID_ARGUMENT", "UpdateProfile", input)
	a.do("UpdateProfile", input)
	a.expect("VERSION_CONFLICT", "UpdateProfile", input)
	b.expect("INVALID_ARGUMENT", "GetProfile", obj{"user_id": a.uid, "preview_as": "friends"})
	for range 2 {
		out := b.do("GetAvatar", obj{"user_id": a.uid})
		check(t, out["content_type"], "image/jpeg")
		data, err := base64.StdEncoding.DecodeString(out["data"].(string))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(data, []byte{255, 216}) {
			t.Fatal("invalid output format")
		}
	}
	profiles := items(b.do("BatchProfiles", obj{"user_ids": []string{a.uid, b.uid, a.uid}}), "profiles")
	check(t, len(profiles), 2)
	check(t, len(profiles[0].(obj)["fields"].(obj)), 0)
}

func TestAntiHarassment(t *testing.T) {
	f := start(t, false)
	a, b := f.register(), f.register()
	b.do("SetGreetingPolicy", obj{"enabled": false})
	greet := operation(obj{"user_id": b.uid, "text": "第一条"})
	a.expect("CONTACT_RESTRICTED", "SendGreeting", greet)
	b.do("SetGreetingPolicy", obj{"enabled": true})
	first := a.do("ApplyFriend", greet)
	reverse := b.do("ApplyFriend", operation(obj{"user_id": a.uid}))
	check(t, first["application_id"], reverse["application_id"])
	check(t, reverse["friends"], false)
	a.do("DecideFriend", operation(obj{"user_id": b.uid, "decision": "cancel", "id": first["application_id"]}))
	a.expect("CONTACT_RESTRICTED", "ApplyFriend", operation(with(greet, obj{"text": "第二条"})))
	a.expect("CONTACT_RESTRICTED", "SendGreeting", operation(with(greet, obj{"text": "第二条"})))
	hello := a.do("SendGreeting", greet)
	decision := operation(obj{"user_id": a.uid, "decision": "reject", "id": hello["greeting_id"]})
	b.do("DecideGreeting", decision)
	a.expect("CONTACT_RESTRICTED", "SendGreeting", operation(greet))
	b.do("DecideGreeting", operation(with(decision, obj{"decision": "restore"})))
	a.send(obj{"conversation_id": hello["conversation_id"]}, "restored")
}

func TestQuotas(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.SenderLimit = 1; c.RecipientLimit = 1; c.LoginLimit = 1 })
	a, b, c := f.register(), f.register(), f.register()
	a.do("SendGreeting", operation(obj{"user_id": b.uid, "text": "hey"}))
	a.expect("RATE_LIMITED", "SendGreeting", operation(obj{"user_id": c.uid, "text": "hey"}))
	c.expect("RATE_LIMITED", "SendGreeting", operation(obj{"user_id": b.uid, "text": "hey"}))
	args := obj{"account": b.account, "device_id": "test", "password": "wrong-password"}
	a.expect("INVALID_CREDENTIALS", "Login", args)
	a.expect("RATE_LIMITED", "Login", args)
}

func TestDisabledAccountBlocksNewInteractions(t *testing.T) {
	f := start(t, false, func(*app.Config) {})
	checkDisabledAccount(t, f, func(uid string) {
		if err := f.app.Auth.SetEnabled(t.Context(), uid, false); err != nil {
			t.Fatal(err)
		}
	})
}

func checkDisabledAccount(t *testing.T, f *fixture, disable func(string)) {
	t.Helper()
	a, b, c := f.register(), f.register(), f.register()
	scope := a.connect(b)
	cid := scope["conversation_id"].(string)
	peer := obj{"user_id": b.uid}
	send := with(scope, obj{"client_msg_id": "saved", "text": "原有记录"})
	saved := a.do("SendMessage", send)
	check(t, a.overview(cid)["grant"].(obj)["can_send"], true)
	check(t, one(t, a.do("ListContacts", nil), "contacts")["direct_allowed"], true)
	disable(b.uid)
	b.expect("UNAUTHENTICATED", "ListSessions", nil)
	b.expect("UNAUTHENTICATED", "RefreshSession", obj{"refresh_token": b.refresh})
	a.expect("CONTACT_RESTRICTED", "SendMessage", with(send, obj{"client_msg_id": "new"}))
	a.expect("CONTACT_RESTRICTED", "SetReaction", operation(with(scope, obj{"message_id": saved["message_id"], "emoji": "👍"})))
	check(t, a.do("SendMessage", send)["message_id"], saved["message_id"])
	check(t, one(t, a.do("GetHistory", scope), "messages")["message_id"], saved["message_id"])
	for _, id := range []string{b.uid, "u-unknown"} {
		c.expect("CONTACT_RESTRICTED", "ApplyFriend", operation(obj{"user_id": id}))
		c.expect("CONTACT_RESTRICTED", "SendGreeting", operation(obj{"user_id": id, "text": "招呼"}))
		c.expect("CONTACT_RESTRICTED", "ChangeContact", operation(obj{"user_id": id, "action": "block"}))
	}
	check(t, a.overview(cid)["grant"].(obj)["can_send"], false)
	check(t, one(t, a.do("ListContacts", nil), "contacts")["direct_allowed"], false)
	contact := a.do("GetContact", peer)
	check(t, contact["direct_allowed"], false)
	check(t, contact["friends"], true)
	g := a.create()
	a.expect("CONTACT_RESTRICTED", "ChangeMember", g.change(a, "invite", b))
	removed := a.do("ChangeContact", operation(with(peer, obj{"action": "delete_friend", "expected_version": contact["version"]})))
	check(t, removed["friends"], false)
	check(t, one(t, a.do("GetHistory", scope), "messages")["message_id"], saved["message_id"])
}
