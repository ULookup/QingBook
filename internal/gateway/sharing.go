package gateway

import (
	"google.golang.org/protobuf/proto"

	calendarpb "qingbook/internal/services/calendar/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagepb "qingbook/internal/services/message/proto"
	spacepb "qingbook/internal/services/space/proto"
)

// Pausing new sharing must leave withdrawal, removal, recall, cancellation,
// status checks and ordinary text messages available on both transports.
func sharingWrite(method string, in proto.Message) bool {
	switch method {
	case messagepb.Message_UploadChatImage_FullMethodName,
		messagepb.Message_BeginChatFile_FullMethodName,
		messagepb.Message_PutChatFilePart_FullMethodName,
		messagepb.Message_FinishChatFile_FullMethodName,
		calendarpb.Calendar_AddAlbumPhoto_FullMethodName,
		spacepb.Space_PrepareAlbumPost_FullMethodName,
		spacepb.Space_PublishAlbumPost_FullMethodName,
		spacepb.Space_PrepareRecruitment_FullMethodName,
		spacepb.Space_PublishRecruitment_FullMethodName,
		grouppb.Group_CreateJoinLink_FullMethodName,
		grouppb.Group_ApplyFromEntry_FullMethodName:
		return true
	}
	switch r := in.(type) {
	case *messagepb.Send:
		return r.UploadId != "" || r.Type == "image" || r.Type == "pdf"
	case *grouppb.MemberChange:
		return r.Action == "approve" && r.JoinRequestId != ""
	}
	return false
}
