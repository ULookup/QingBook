// Package configcenter is the private, versioned source of model credentials.
// Only the management listener can update settings. The assistant gets a
// typed snapshot per invocation, with a separate credential for internal RPC.
package configcenter

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	p "qingbook/internal/platform"
	"qingbook/internal/services/config-center/modelconfig"
	configcenterpb "qingbook/internal/services/config-center/proto"
)

type Service struct {
	configcenterpb.UnimplementedConfigCenterServer
	db            *p.DB
	aead          cipher.AEAD
	admin, reader string
	loopback      bool
}

func New(db *p.DB, master, admin, reader string, loopback bool) (*Service, error) {
	s := &Service{db: db, admin: admin, reader: reader, loopback: loopback}
	if master == "" && admin == "" && reader == "" {
		return s, nil
	}
	key, err := base64.StdEncoding.DecodeString(master)
	if err != nil || len(key) != 32 || len(admin) < 32 || len(reader) < 32 || admin == reader || admin == master || reader == master {
		return nil, errors.New("invalid config center bootstrap credentials")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	s.aead, err = cipher.NewGCMWithRandomNonce(block)
	return s, err
}

func aad(version int64) []byte { return []byte(fmt.Sprintf("qingbook/model/%d", version)) }

func (s *Service) read(q *gorm.DB, versionOnly bool) (*configcenterpb.ModelConfig, error) {
	c := modelconfig.Defaults()
	var row ModelConfig
	if versionOnly {
		q = q.Select("version", "enabled")
	}
	err := q.Where(p.Fields{"slot_id": 1}).Take(&row).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	c.Version, c.Enabled = row.Version, row.Enabled
	if !c.Enabled || versionOnly {
		return &configcenterpb.ModelConfig{Settings: c}, nil
	}
	plain, err := s.aead.Open(nil, nil, row.Sealed, aad(c.Version))
	if err != nil {
		return nil, p.Unavailable
	}
	result := new(configcenterpb.ModelConfig)
	if proto.Unmarshal(plain, result) != nil || modelconfig.Validate(result, s.loopback) != nil || result.Settings.Version != c.Version {
		return nil, p.Unavailable
	}
	modelconfig.ApplyAgentDefaults(result.Settings)
	return result, nil
}

func (s *Service) ReadModelConfig(ctx context.Context, r *configcenterpb.ModelAccess) (*configcenterpb.ModelConfig, error) {
	if s.aead == nil {
		return nil, modelconfig.Disabled
	}
	if !p.EqualToken(r.Token, s.reader) {
		return nil, p.Forbidden
	}
	v, err := s.read(s.db.WithContext(ctx), r.VersionOnly)
	if err != nil {
		return nil, err
	}
	if !v.Settings.Enabled {
		return nil, modelconfig.Disabled
	}
	return v, nil
}

type update struct {
	Expected *int64          `json:"expected_version"`
	Settings json.RawMessage `json:"settings"`
	Key      string          `json:"api_key"`
}

func view(v *configcenterpb.ModelConfig) any {
	// Keep explicitly disabled context sources and tools at zero on
	// read/modify/write. The version belongs to the compare-and-set envelope.
	data, _ := (protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}).Marshal(v.Settings)
	var fields map[string]any
	_ = json.Unmarshal(data, &fields)
	delete(fields, "version")
	return map[string]any{"version": v.Settings.Version, "enabled": v.Settings.Enabled, "settings": fields, "has_api_key": v.ApiKey != ""}
}

func (s *Service) save(r *http.Request) (any, error) {
	ctx := r.Context()
	var in update
	var flag struct {
		Enabled *bool `json:"enabled"`
	}
	settings := modelconfig.Defaults()
	if p.DecodeJSON(r.Body, &in) != nil || in.Expected == nil || *in.Expected < 0 ||
		json.Unmarshal(in.Settings, &flag) != nil || flag.Enabled == nil ||
		p.DecodeJSON(bytes.NewReader(in.Settings), settings) != nil || settings.Version != 0 {
		return nil, p.Invalid
	}
	v := &configcenterpb.ModelConfig{Settings: settings, ApiKey: in.Key}
	err := s.db.Write(ctx, func(tx *gorm.DB) error {
		if err := p.InsertOnce(tx, &ModelConfig{SlotID: 1}); err != nil {
			return err
		}
		old, err := s.read(p.Lock(tx), !settings.Enabled || in.Key != "")
		if err != nil {
			return err
		}
		if old.Settings.Version != *in.Expected {
			return p.Conflict
		}
		next := *in.Expected + 1
		var sealed []byte
		if v.Settings.Enabled {
			// A host or path change always requires a fresh explicit credential.
			if v.ApiKey == "" && old.Settings.Endpoint == v.Settings.Endpoint {
				v.ApiKey = old.ApiKey
			}
			v.Settings.Version = next
			if err := modelconfig.Validate(v, s.loopback); err != nil {
				return err
			}
			data, err := proto.Marshal(v)
			if err != nil {
				return err
			}
			sealed = s.aead.Seal(nil, nil, data, aad(next))
		} else {
			if in.Key != "" {
				return p.Invalid
			}
			v.Settings = modelconfig.Defaults()
			v.Settings.Version = next
		}
		if err = tx.Model(&ModelConfig{}).Where(p.Fields{"slot_id": 1}).
			Updates(p.Fields{"version": next, "enabled": v.Settings.Enabled, "sealed": sealed}).Error; err != nil {
			return err
		}
		return tx.Create(&ConfigAudit{Version: next, ChangedAt: p.Now(), OperatorID: "credential-" + p.Hash([]byte(s.admin))[:16], Enabled: v.Settings.Enabled, Rotated: in.Key != ""}).Error
	})
	if err != nil {
		return nil, err
	}
	p.Count("model_config_updated")
	return view(v), nil
}

func (s *Service) Register(mux *http.ServeMux) {
	if s.aead == nil {
		return
	}
	mux.HandleFunc("GET /admin/v1/ai", p.Admin(s.admin, func(r *http.Request) (any, error) {
		v, err := s.read(s.db.WithContext(r.Context()), false)
		if err != nil {
			return nil, err
		}
		return view(v), nil
	}))
	mux.HandleFunc("PUT /admin/v1/ai", p.Admin(s.admin, s.save))
}
