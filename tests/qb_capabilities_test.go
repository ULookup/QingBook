package tests

import (
	"testing"

	"qingbook/internal/app"
)

func TestQBSharingPause(t *testing.T) {
	f := start(t, false, func(c *app.Config) { c.PauseSharing = true })
	a, b := f.register(), f.register()
	v := a.do("GetBusinessCapabilities", nil)
	check(t, v["revision"], 1)
	check(t, len(items(v, "supported")), 17)
	check(t, v["paused"], []string{"QB07", "QB13", "QB16", "QB17", "QB19"})
	for _, op := range []string{"UploadChatImage", "BeginChatFile", "PutChatFilePart", "FinishChatFile", "AddAlbumPhoto", "PrepareAlbumPost", "PublishAlbumPost", "CreateJoinLink", "PrepareRecruitment", "PublishRecruitment", "ApplyFromEntry"} {
		a.expect("FORBIDDEN", op, obj{})
	}
	a.expect("FORBIDDEN", "ChangeMember", obj{"action": "approve", "join_request_id": "r-test"})
	scope := a.connect(b)
	for _, op := range []string{"SendMessage", "EnqueueMessage"} {
		a.expect("FORBIDDEN", op, with(scope, obj{"client_msg_id": "replay", "type": "image", "upload_id": "u-test"}))
	}
	a.send(scope, "ordinary text")
	check(t, one(t, b.do("GetHistory", scope), "messages")["text"], "ordinary text")
}
