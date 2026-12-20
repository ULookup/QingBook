package rpc

import (
	assistantpb "qingbook/internal/services/assistant/proto"
	authpb "qingbook/internal/services/auth/proto"
	calendarpb "qingbook/internal/services/calendar/proto"
	configcenterpb "qingbook/internal/services/config-center/proto"
	conversationpb "qingbook/internal/services/conversation/proto"
	friendpb "qingbook/internal/services/friend/proto"
	grouppb "qingbook/internal/services/group/proto"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	receiptpb "qingbook/internal/services/receipt/proto"
	recommendationpb "qingbook/internal/services/recommendation/proto"
	searchpb "qingbook/internal/services/search/proto"
	spacepb "qingbook/internal/services/space/proto"
	userpb "qingbook/internal/services/user/proto"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// Services binds each deployment target to its single service.proto contract.
// Only listed services participate in connection setup and gateway discovery.
func Services() map[string]protoreflect.ServiceDescriptor {
	return map[string]protoreflect.ServiceDescriptor{
		"auth":           authpb.File_services_auth_proto_service_proto.Services().Get(0),
		"user":           userpb.File_services_user_proto_service_proto.Services().Get(0),
		"friend":         friendpb.File_services_friend_proto_service_proto.Services().Get(0),
		"group":          grouppb.File_services_group_proto_service_proto.Services().Get(0),
		"message":        messagepb.File_services_message_proto_service_proto.Services().Get(0),
		"message-store":  messagestorepb.File_services_message_store_proto_service_proto.Services().Get(0),
		"conversation":   conversationpb.File_services_conversation_proto_service_proto.Services().Get(0),
		"receipt":        receiptpb.File_services_receipt_proto_service_proto.Services().Get(0),
		"recommendation": recommendationpb.File_services_recommendation_proto_service_proto.Services().Get(0),
		"search":         searchpb.File_services_search_proto_service_proto.Services().Get(0),
		"space":          spacepb.File_services_space_proto_service_proto.Services().Get(0),
		"calendar":       calendarpb.File_services_calendar_proto_service_proto.Services().Get(0),
		"assistant":      assistantpb.File_services_assistant_proto_service_proto.Services().Get(0),
		"config-center":  configcenterpb.File_services_config_center_proto_service_proto.Services().Get(0),
	}
}
