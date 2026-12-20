package app

import (
	"fmt"

	"google.golang.org/grpc"

	"qingbook/internal/events"
	p "qingbook/internal/platform"
	"qingbook/internal/services/assistant"
	assistantpb "qingbook/internal/services/assistant/proto"
	"qingbook/internal/services/auth"
	authpb "qingbook/internal/services/auth/proto"
	"qingbook/internal/services/calendar"
	calendarpb "qingbook/internal/services/calendar/proto"
	configcenter "qingbook/internal/services/config-center"
	configcenterpb "qingbook/internal/services/config-center/proto"
	"qingbook/internal/services/conversation"
	conversationpb "qingbook/internal/services/conversation/proto"
	"qingbook/internal/services/friend"
	friendpb "qingbook/internal/services/friend/proto"
	"qingbook/internal/services/group"
	grouppb "qingbook/internal/services/group/proto"
	"qingbook/internal/services/message"
	messagestore "qingbook/internal/services/message-store"
	messagestorepb "qingbook/internal/services/message-store/proto"
	messagepb "qingbook/internal/services/message/proto"
	"qingbook/internal/services/receipt"
	receiptpb "qingbook/internal/services/receipt/proto"
	"qingbook/internal/services/recommendation"
	recommendationpb "qingbook/internal/services/recommendation/proto"
	searchpb "qingbook/internal/services/search/proto"
	"qingbook/internal/services/space"
	spacepb "qingbook/internal/services/space/proto"
	"qingbook/internal/services/user"
	userpb "qingbook/internal/services/user/proto"
)

// The same list selects databases for migrations, local runs and relay validation.
var schemas = map[string][]any{
	"user":           user.Models,
	"friend":         friend.Models,
	"group":          group.Models,
	"message-store":  messagestore.Models,
	"conversation":   conversation.Models,
	"receipt":        receipt.Models,
	"space":          space.Models,
	"recommendation": recommendation.Models,
	"calendar":       calendar.Models,
	"assistant":      assistant.Models,
	"config-center":  configcenter.Models,
}

// These handlers also run in background roles that have no RPC listener.
func (a *Runtime) initServices() {
	c, clients := a.Config, a.RPC
	a.Auth = &auth.Service{
		Redis: a.authRedis, AccessTTL: c.AccessTTL, RefreshTTL: c.RefreshTTL,
		Cost: c.BcryptCost, LoginLimit: c.LoginLimit, RegisterLimit: c.RegisterLimit,
		Changed: func(uid string) {
			// A lost hint can delay socket closure. Each command and hint
			// still checks the current credential with Auth.
			if a.Bus != nil && a.Bus.Publish(uid, events.Hint{Kind: "session.changed", Time: p.Now()}) != nil {
				p.Count("session_hint_failure")
			}
		},
	}
	a.Store = &messagestore.Service{Cache: a.views,
		DB: a.DB["message-store"], Shards: a.shards, Objects: a.objects,
		ScanPDF:   pdfScanner(c.ClamdSocket),
		RecallTTL: c.RecallTTL, AppendBatch: c.AppendBatch, IndexToken: c.IndexToken,
	}
	a.message = &message.Service{
		Auth: clients.Auth, Friend: clients.Friend, Group: clients.Group,
		Store: clients.Store, Conversation: clients.Conversation,
	}
	if a.writes != nil {
		a.message.Queue = a.writes
	}
	a.Friend = &friend.Service{
		DB: a.DB["friend"], Auth: clients.Auth, Store: clients.Store,
		SenderLimit: c.SenderLimit, RecipientLimit: c.RecipientLimit,
	}
	a.Conversation = &conversation.Service{Cache: a.views,
		DB: a.DB["conversation"], Friend: clients.Friend, Group: clients.Group,
		Store: clients.Store, Receipt: clients.Receipt,
	}
	a.Recommendation = &recommendation.Service{DB: a.DB["recommendation"]}
	a.Space = &space.Service{
		Recommendation: clients.Recommendation, IndexToken: c.IndexToken,
		Group: clients.Group, Conversation: clients.Conversation,
		DB: a.DB["space"], Objects: a.objects, Auth: clients.Auth,
		Friend: clients.Friend, Calendar: clients.Calendar,
	}
	if c.SearchEnabled {
		a.Space.Search, a.message.Search = clients.Search, clients.Search
	}
	if a.Search != nil && (c.Role == "search-indexer" || c.Role == "local") {
		a.Indexer = a.Search.Indexer(clients.Space, clients.Store, c.IndexToken)
	}
	a.Calendar = &calendar.Service{
		Friend: clients.Friend, DB: a.DB["calendar"], Auth: clients.Auth, Group: clients.Group, Message: clients.Message,
	}
}

func (a *Runtime) registerService(name string, server grpc.ServiceRegistrar) error {
	c, db, clients := a.Config, a.DB[name], a.RPC
	loopback := c.AllowModelLoopback && c.Role == "local"
	switch name {
	case "auth":
		authpb.RegisterAuthServer(server, a.Auth)
	case "user":
		userpb.RegisterUserServer(server, &user.Service{
			DB: db, Auth: clients.Auth, Friend: clients.Friend, Objects: a.objects, Cache: a.cache,
		})
	case "friend":
		friendpb.RegisterFriendServer(server, a.Friend)
	case "group":
		grouppb.RegisterGroupServer(server, &group.Service{Cache: a.views,
			DB: db, Auth: clients.Auth, Friend: clients.Friend, Store: clients.Store, Calendar: clients.Calendar, Space: clients.Space, MaxMembers: c.MaxMembers,
		})
	case "message":
		messagepb.RegisterMessageServer(server, a.message)
	case "message-store":
		messagestorepb.RegisterMessageStoreServer(server, a.Store)
	case "conversation":
		conversationpb.RegisterConversationServer(server, a.Conversation)
	case "receipt":
		receiptpb.RegisterReceiptServer(server, &receipt.Service{Cache: a.views, BatchSize: c.ReceiptBatch, Window: c.ReceiptWindow, Timeout: c.Timeout,
			DB: db, Friend: clients.Friend, Group: clients.Group, Message: clients.Message,
			SnapshotTTL: c.SnapshotTTL,
		})
	case "recommendation":
		recommendationpb.RegisterRecommendationServer(server, a.Recommendation)
	case "search":
		if a.Search == nil {
			searchpb.RegisterSearchServer(server, searchpb.UnimplementedSearchServer{})
		} else {
			searchpb.RegisterSearchServer(server, a.Search)
		}
	case "space":
		spacepb.RegisterSpaceServer(server, a.Space)
	case "calendar":
		calendarpb.RegisterCalendarServer(server, a.Calendar)
	case "assistant":
		a.Assistant = assistant.New(db, assistant.Clients{
			Auth: clients.Auth, Calendar: clients.Calendar, ConfigCenter: clients.ConfigCenter,
			Friend: clients.Friend, Space: clients.Space,
			Group: clients.Group, Message: clients.Message,
		}, c.ConfigReadToken, loopback, c.AIConcurrency)
		if a.vectors != nil {
			a.Assistant.Vectors = a.vectors
		}
		assistantpb.RegisterAssistantServer(server, a.Assistant)
	case "config-center":
		center, err := configcenter.New(db, c.ConfigMasterKey, c.ConfigAdminToken, c.ConfigReadToken, loopback)
		if err != nil {
			return err
		}
		a.ConfigCenter = center
		configcenterpb.RegisterConfigCenterServer(server, center)
	default:
		return fmt.Errorf("unknown RPC target %q", name)
	}
	return nil
}
