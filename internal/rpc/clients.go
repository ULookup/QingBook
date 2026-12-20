// Package rpc wires typed gRPC clients and service descriptors to deployment names.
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

	"google.golang.org/grpc"
)

type Clients struct {
	Auth           authpb.AuthClient
	User           userpb.UserClient
	Friend         friendpb.FriendClient
	Group          grouppb.GroupClient
	Store          messagestorepb.MessageStoreClient
	Message        messagepb.MessageClient
	Conversation   conversationpb.ConversationClient
	Receipt        receiptpb.ReceiptClient
	Recommendation recommendationpb.RecommendationClient
	Search         searchpb.SearchClient
	Space          spacepb.SpaceClient
	Calendar       calendarpb.CalendarClient
	Assistant      assistantpb.AssistantClient
	ConfigCenter   configcenterpb.ConfigCenterClient
}

func NewClients(conns map[string]grpc.ClientConnInterface) Clients {
	return Clients{
		Auth:           authpb.NewAuthClient(conns["auth"]),
		User:           userpb.NewUserClient(conns["user"]),
		Friend:         friendpb.NewFriendClient(conns["friend"]),
		Group:          grouppb.NewGroupClient(conns["group"]),
		Store:          messagestorepb.NewMessageStoreClient(conns["message-store"]),
		Message:        messagepb.NewMessageClient(conns["message"]),
		Conversation:   conversationpb.NewConversationClient(conns["conversation"]),
		Receipt:        receiptpb.NewReceiptClient(conns["receipt"]),
		Recommendation: recommendationpb.NewRecommendationClient(conns["recommendation"]),
		Search:         searchpb.NewSearchClient(conns["search"]),
		Space:          spacepb.NewSpaceClient(conns["space"]),
		Calendar:       calendarpb.NewCalendarClient(conns["calendar"]),
		Assistant:      assistantpb.NewAssistantClient(conns["assistant"]),
		ConfigCenter:   configcenterpb.NewConfigCenterClient(conns["config-center"]),
	}
}
