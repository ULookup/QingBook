// Package app wires the independently deployable services. Only cmd/local
// combines roles. It uses the same gRPC handlers over loopback TCP.
package app

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"qingbook/internal/events"
	"qingbook/internal/rpc"
	"qingbook/internal/services/assistant/vector"
	"qingbook/internal/writequeue"
)

type Config struct {
	Role         string
	Domain       string
	HTTPAddr     string
	AdminAddr    string
	GRPCAddr     string
	Origin       string
	TrustedHops  int
	PauseSharing bool
	Timeout      time.Duration
	Targets      map[string]string

	DataDir             string
	DSN                 string
	Redis               string
	AuthRedis           string
	CacheKey            string
	ReceiptBatch        int
	ReceiptWindow       time.Duration
	NATS                string
	Kafka               string
	Topic               string
	RecommendationTopic string
	SearchEnabled       bool
	ESURL               string
	ESUsername          string
	ESPassword          string
	ESPrefix            string
	IndexToken          string
	ReconcileInterval   time.Duration
	ClamdSocket         string
	S3Endpoint          string
	S3Access            string
	S3Secret            string
	S3Bucket            string
	S3TLS               bool
	AutoMigrate         bool
	MaxOpen             int
	MaxPending          int
	AppendBatch         int
	MessagePrimaries    []string
	MessageReplicas     []string
	MessageTables       int
	AsyncWrites         bool
	WriteQueue          writequeue.Config

	BcryptCost      int
	AccessTTL       time.Duration
	RefreshTTL      time.Duration
	LoginLimit      int
	RegisterLimit   int
	SenderLimit     int
	RecipientLimit  int
	MaxMembers      int
	RecallTTL       time.Duration
	SnapshotTTL     time.Duration
	HotTTL          time.Duration
	Prune           bool
	ArchiveInterval time.Duration

	ConfigMasterKey  string
	ConfigAdminToken string
	ConfigReadToken  string
	ModerationToken  string
	AIConcurrency    int
	Memory           vector.Config
	ReminderInterval time.Duration
	// Test fixtures can explicitly inject a loopback server. No environment
	// variable enables cleartext model transport in deployed roles.
	AllowModelLoopback bool
	OTLP               string
	Sample             float64

	// ManualWorkers is only for deterministic, in-process integration tests.
	ManualWorkers bool
}

func ReadConfig(role string) (Config, error) {
	return readConfig(role, false)
}

func readConfig(role string, migrateOnly bool) (Config, error) {
	var err error
	env := func(k, def string) string {
		if v, ok := os.LookupEnv("QS_" + k); ok {
			return v
		}
		return def
	}
	bad := func(k string) { err = fmt.Errorf("invalid QS_%s", k) }
	num := func(k string, def int) int {
		n, e := strconv.Atoi(env(k, strconv.Itoa(def)))
		if e != nil || n < 1 {
			bad(k)
		}
		return n
	}
	dur := func(k, def string) time.Duration {
		d, e := time.ParseDuration(env(k, def))
		if e != nil || d < 0 {
			bad(k)
		}
		return d
	}
	flag := func(k string, def bool) bool {
		b, e := strconv.ParseBool(env(k, strconv.FormatBool(def)))
		if e != nil {
			bad(k)
		}
		return b
	}
	dataDir, dsn := env("DATA_DIR", ".data"), env("MYSQL_DSN", "")
	maxOpen := num("DB_MAX_OPEN", 20)
	if migrateOnly {
		c := Config{Role: role, DataDir: dataDir, DSN: dsn, MaxOpen: maxOpen, AutoMigrate: true}
		if err != nil {
			return c, err
		}
		if role != "local" && schemas[role] == nil {
			return c, errors.New("this role does not own a database")
		}
		if err := c.readStorage(true); err != nil {
			return c, err
		}
		return c, c.validateDatabase()
	}

	host := ""
	if role == "local" {
		host = "127.0.0.1"
	}
	c := Config{
		Role:                role,
		ClamdSocket:         env("CLAMD_SOCKET", ""),
		PauseSharing:        flag("PAUSE_SHARING", false),
		Domain:              env("DOMAIN", ""),
		HTTPAddr:            env("HTTP_ADDR", host+":8080"),
		AdminAddr:           env("ADMIN_ADDR", host+":9090"),
		GRPCAddr:            env("GRPC_ADDR", ":9000"),
		Origin:              env("ALLOWED_ORIGIN", ""),
		DataDir:             dataDir,
		DSN:                 dsn,
		ReceiptBatch:        num("RECEIPT_BATCH", 32),
		ReceiptWindow:       dur("RECEIPT_WINDOW", "1ms"),
		NATS:                env("NATS_URL", ""),
		Kafka:               env("KAFKA_BROKERS", ""),
		Topic:               env("KAFKA_TOPIC", "qs.events.v1"),
		RecommendationTopic: env("RECOMMENDATION_TOPIC", events.RecommendationTopic),
		OTLP:                env("OTLP_ENDPOINT", ""),
		S3Endpoint:          env("S3_ENDPOINT", ""),
		S3Access:            env("S3_ACCESS_KEY", ""),
		S3Secret:            env("S3_SECRET_KEY", ""),
		S3Bucket:            env("S3_BUCKET", "qingbook"),
		S3TLS:               flag("S3_TLS", true),
		Prune:               flag("PRUNE_EVENTS", false),
		AutoMigrate:         role != "memory-worker" && flag("AUTO_MIGRATE", true),
		MaxPending:          num("OUTBOX_MAX_PENDING", 1000000),
		AppendBatch:         num("APPEND_BATCH", 64),
		MaxOpen:             maxOpen,
		MaxMembers:          num("MAX_MEMBERS", 2000),
		BcryptCost:          num("BCRYPT_COST", 11),
		LoginLimit:          num("LOGIN_LIMIT", 20),
		RegisterLimit:       num("REGISTER_LIMIT", 20),
		SenderLimit:         num("CONTACT_SENDER_LIMIT", 30),
		RecipientLimit:      num("CONTACT_RECIPIENT_LIMIT", 60),
		AccessTTL:           dur("ACCESS_TTL", "2h"),
		RefreshTTL:          dur("REFRESH_TTL", "720h"),
		RecallTTL:           dur("RECALL_TTL", "2m"),
		SnapshotTTL:         dur("SNAPSHOT_TTL", "2m"),
		HotTTL:              dur("HOT_TTL", "720h"),
		Timeout:             dur("TIMEOUT", "5s"),
		ArchiveInterval:     dur("ARCHIVE_INTERVAL", "1m"),
		Targets:             map[string]string{},
		AIConcurrency:       num("AI_CONCURRENCY", 16),
		ReminderInterval:    dur("REMINDER_INTERVAL", "1s"),
	}
	if role == "space" || role == "message" || role == "local" {
		// Deployed readers have a Search RPC target. The standalone SQLite
		// process hosts Search itself and needs an explicit ES endpoint.
		c.SearchEnabled = flag("SEARCH_ENABLED", role != "local" || env("ES_URL", "") != "")
	}
	if role == "space" || role == "message-store" || role == "search-indexer" || role == "local" {
		c.IndexToken = env("INDEX_TOKEN", "")
	}
	if role == "search" || role == "search-indexer" || role == "local" && c.SearchEnabled {
		c.ESURL = env("ES_URL", "")
		c.ESUsername = env("ES_USERNAME", "")
		c.ESPassword = env("ES_PASSWORD", "")
		c.ESPrefix = env("ES_PREFIX", "qingbook")
		c.ReconcileInterval = dur("SEARCH_RECONCILE_INTERVAL", "24h")
	}
	if role == "auth" {
		c.DSN = ""
	}
	if role == "local" || role == "auth" {
		c.AuthRedis = env("AUTH_REDIS_URL", "")
	}
	if slices.Contains([]string{"local", "user", "group", "conversation", "message-store", "receipt"}, role) {
		c.Redis = env("REDIS_URL", "")
		if role != "user" {
			c.CacheKey = env("CACHE_KEY", "")
		}
	}
	if role == "local" || role == "config-center" {
		c.ConfigMasterKey = env("CONFIG_MASTER_KEY", "")
		c.ConfigAdminToken = env("CONFIG_ADMIN_TOKEN", "")
	}
	if role == "local" || role == "assistant" || role == "config-center" {
		c.ConfigReadToken = env("CONFIG_READ_TOKEN", "")
	}
	if role == "local" || role == "assistant" || role == "memory-worker" {
		c.Memory = vector.Config{
			QdrantURL: env("MEMORY_QDRANT_URL", ""), QdrantKey: env("MEMORY_QDRANT_KEY", ""),
			EncoderURL: env("MEMORY_ENCODER_URL", ""), EncoderKey: env("MEMORY_ENCODER_KEY", ""),
			Collection: env("MEMORY_COLLECTION", ""),
		}
	}
	if role == "local" || role == "space" {
		c.ModerationToken = env("MODERATION_TOKEN", "")
	}
	if role == "local" || role == "message" || role == "message-writer" {
		c.AsyncWrites = flag("ASYNC_WRITES", role == "message-writer")
		if c.AsyncWrites {
			c.WriteQueue = writequeue.Config{
				Seeds:              strings.Split(c.Kafka, ","),
				Topic:              env("WRITE_TOPIC", writequeue.Topic),
				Keys:               env("WRITE_KEYS", ""),
				Partitions:         num("WRITE_PARTITIONS", 8),
				MaxLag:             num("WRITE_MAX_LAG", 100000),
				MaxPartitionLag:    num("WRITE_MAX_PARTITION_LAG", 4096),
				MaxConversationLag: num("WRITE_MAX_CONVERSATION_LAG", 1024),
				MaxPendingAge:      dur("WRITE_MAX_PENDING_AGE", "4s"),
				BatchSize:          c.AppendBatch,
				Timeout:            c.Timeout,
			}
		}
	}
	for name := range rpc.Services() {
		c.Targets[name] = env(strings.ToUpper(strings.ReplaceAll(name, "-", "_"))+"_ADDR", name+":9000")
	}
	var parseErr error
	c.Sample, parseErr = strconv.ParseFloat(env("TRACE_SAMPLE", "0.05"), 64)
	if parseErr != nil || math.IsNaN(c.Sample) || c.Sample < 0 || c.Sample > 1 {
		bad("TRACE_SAMPLE")
	}
	c.TrustedHops, parseErr = strconv.Atoi(env("TRUSTED_PROXY_HOPS", "0"))
	if parseErr != nil || c.TrustedHops < 0 || c.TrustedHops > 16 {
		bad("TRUSTED_PROXY_HOPS")
	}
	if err != nil {
		return c, err
	}
	if err = c.readStorage(false); err != nil {
		return c, err
	}
	return c, c.validate()
}

func (c Config) validate() error {
	if err := c.Memory.Validate(); err != nil {
		return err
	}
	if c.Memory.Enabled() && c.ConfigReadToken != "" && (c.Memory.QdrantKey == c.ConfigReadToken || c.Memory.EncoderKey == c.ConfigReadToken) {
		return errors.New("use dedicated memory service credentials")
	}
	if c.Role == "local" || c.Role == "recommendation" || c.Role == "outbox-relay" && c.Domain == "space" {
		if !events.ValidTopic(c.RecommendationTopic) || c.RecommendationTopic == writequeue.Topic || c.Topic == c.RecommendationTopic || !events.ValidTopic(c.Topic) {
			return errors.New("recommendation requires its own valid Kafka topic")
		}
	}
	if c.AsyncWrites && c.WriteQueue.Topic == c.RecommendationTopic {
		return errors.New("recommendation requires a separate Kafka topic")
	}
	if c.Role == "search" || c.Role == "search-indexer" || c.Role == "local" && c.SearchEnabled {
		if c.ESURL == "" || (c.ESUsername == "") != (c.ESPassword == "") || c.ReconcileInterval < time.Minute {
			return errors.New("set QS_ES_URL, paired credentials and a reconciliation interval of at least one minute")
		}
	}
	if c.Role == "search-indexer" || (c.Role == "local" || c.Role == "space") && c.SearchEnabled || c.IndexToken != "" {
		if len(c.IndexToken) < 32 || strings.IndexFunc(c.IndexToken, func(r rune) bool { return r < '!' || r > '~' }) != -1 ||
			c.IndexToken == c.ModerationToken || c.IndexToken == c.ConfigReadToken || c.IndexToken == c.ConfigAdminToken || c.IndexToken == c.ESPassword {
			return errors.New("set a distinct QS_INDEX_TOKEN of at least 32 printable ASCII bytes")
		}
	}
	if c.Role == "message-writer" && !c.AsyncWrites {
		return errors.New("message-writer requires QS_ASYNC_WRITES")
	}
	if c.AsyncWrites {
		if c.WriteQueue.MaxPendingAge <= 0 {
			return errors.New("QS_WRITE_MAX_PENDING_AGE must be positive")
		}
		if c.WriteQueue.Topic == c.Topic {
			return errors.New("write commands require a separate Kafka topic")
		}
		if err := c.WriteQueue.Validate(); err != nil {
			return err
		}
	}
	if c.Role == "outbox-relay" && (schemas[c.Domain] == nil || c.Domain == "config-center" || c.Domain == "recommendation") {
		return errors.New("set QS_DOMAIN for outbox-relay")
	}
	if c.BcryptCost < 10 || c.BcryptCost > 16 || c.MaxMembers > 2000 {
		return errors.New("bcrypt cost or member limit out of range")
	}
	if c.Role == "auth" && c.AuthRedis == "" {
		return errors.New("set QS_AUTH_REDIS_URL for the dedicated persistent Redis primary")
	}
	if c.AuthRedis != "" {
		if _, err := parseRedisURL(c.AuthRedis); err != nil {
			return errors.New("invalid QS_AUTH_REDIS_URL")
		}
	}
	if c.Redis != "" {
		if _, err := parseRedisURL(c.Redis); err != nil {
			return errors.New("invalid QS_REDIS_URL")
		}
	}
	if c.ReceiptBatch > 128 || c.ReceiptWindow > 50*time.Millisecond {
		return errors.New("receipt batch exceeds 128 requests or 50ms")
	}
	if c.AppendBatch > 64 {
		return errors.New("QS_APPEND_BATCH exceeds 64")
	}
	if c.Timeout == 0 || c.AccessTTL < time.Millisecond || c.RefreshTTL < c.AccessTTL || c.ArchiveInterval == 0 || c.SnapshotTTL == 0 {
		return errors.New("invalid duration")
	}
	if c.ReminderInterval < 100*time.Millisecond || c.AIConcurrency > 512 {
		return errors.New("invalid reminder interval or AI concurrency")
	}
	if c.ModerationToken != "" && (len(c.ModerationToken) < 32 || c.ModerationToken == c.ConfigAdminToken || c.ModerationToken == c.ConfigReadToken) {
		return errors.New("invalid moderation credentials")
	}
	if err := c.validateDatabase(); err != nil || c.Role == "local" {
		return err
	}
	if (c.Role == "gateway" || c.Role == "push" || c.Role == "auth") && c.NATS == "" {
		return errors.New("set QS_NATS_URL")
	}
	if slices.Contains([]string{"push", "conversation-projector", "calendar-projector", "space-projector", "outbox-relay", "recommendation", "search-indexer"}, c.Role) && c.Kafka == "" {
		return errors.New("set QS_KAFKA_BROKERS")
	}
	if c.objects() && c.S3Endpoint == "" {
		return errors.New("set QS_S3_ENDPOINT")
	}
	return nil
}

func (c Config) validateDatabase() error {
	if c.Role == "local" {
		if c.DSN != "" && !strings.Contains(c.DSN, "{domain}") {
			return errors.New("QS_MYSQL_DSN for local must include {domain}")
		}
		return nil
	}
	if len(c.databases()) != 0 && c.DSN == "" && len(c.MessagePrimaries) == 0 {
		return errors.New("set QS_MYSQL_DSN")
	}
	return nil
}

func (c Config) objects() bool {
	return slices.Contains([]string{"local", "user", "space", "message-store", "archive-worker"}, c.Role)
}

func (c Config) databases() []string {
	switch c.Role {
	case "local":
		return slices.Sorted(maps.Keys(schemas))
	case "archive-worker", "message-writer":
		return []string{"message-store"}
	case "calendar-projector", "reminder-worker":
		return []string{"calendar"}
	case "memory-worker":
		return []string{"assistant"}
	case "space-projector":
		return []string{"space"}
	case "conversation-projector":
		return []string{"conversation"}
	case "outbox-relay":
		return []string{c.Domain}
	default:
		if schemas[c.Role] != nil {
			return []string{c.Role}
		}
	}
	return nil
}
