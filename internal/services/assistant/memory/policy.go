package memory

import (
	"slices"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	p "qingbook/internal/platform"
)

func Read(db *gorm.DB, uid string) (Policy, error) {
	state := Policy{UID: uid}
	err := db.Where(p.Fields{"uid": uid}).Limit(1).Find(&state).Error
	return state, err
}

func Lock(tx *gorm.DB, uid string) (Policy, error) {
	if err := p.InsertOnce(tx, &Policy{UID: uid}); err != nil {
		return Policy{}, err
	}
	return Read(p.Lock(tx), uid)
}

func (s *Policy) Change(tx *gorm.DB, enabled bool) error {
	return s.Consent(tx, enabled, 0)
}

// Consent is called under the owner lock. A new declaration can authorize
// future context without reclassifying prior turns or resetting preferences.
func (s *Policy) Consent(tx *gorm.DB, enabled bool, notice int) error {
	if notice < 0 || notice > NoticeVersion {
		return p.Invalid
	}
	if s.Enabled == enabled {
		if enabled && notice > s.Notice {
			s.Notice = notice
			return tx.Model(s).Update("notice", notice).Error
		}
		return nil
	}
	// Revoke SQL access and invalidate pending writes in the same transaction.
	// Index erasure is retried independently. No old generation can be read.
	if enabled {
		// Only a new opt-in can default to the current notice. An existing
		// grant may be extended only with an explicit notice version above.
		if notice == 0 {
			notice = NoticeVersion
		}
		s.History++
	} else if err := s.Forget(tx, []string{"*"}); err != nil {
		return err
	}
	s.Enabled = enabled
	s.Version++
	s.ChangedAt = p.Now()
	s.Notice = 0
	if enabled {
		s.Notice = notice
	}
	s.Sequence = 0
	s.LearnAfter = 0
	s.Cutoffs = nil
	return tx.Save(s).Error
}

// Start must be called with the owner's policy locked. Assign the order before
// inference, including in other threads. No slow work happens under this lock.
func (s *Policy) Start(tx *gorm.DB, forget []string) error {
	if !s.Enabled {
		return nil
	}
	s.Sequence++
	if len(forget) > 0 {
		if err := s.Forget(tx, forget); err != nil {
			return err
		}
	}
	return tx.Model(s).Select("sequence_no", "learn_after", "history_generation", "cutoffs").Updates(s).Error
}

func (s Policy) accepts(key string, seq int64) bool {
	if !s.Enabled || seq < 1 || seq > s.Sequence || seq < s.Cutoffs["*"] || seq < s.Cutoffs[p.Hash([]byte("="+key))] {
		return false
	}
	for key != "" {
		if seq < s.Cutoffs[p.Hash([]byte(key))] {
			return false
		}
		i := strings.LastIndexByte(key, '.')
		if i < 0 {
			break
		}
		key = key[:i]
	}
	return true
}

// Prefixes represent explicit forget requests. A key prefixed by '=' only
// orders that exact field, so removing e.g. travel.hotel cannot suppress a
// pending, independent travel.hotel.location. Bound both kinds together.
func (s *Policy) setCutoff(key string, seq int64) {
	if key == "*" {
		s.Cutoffs = map[string]int64{"*": seq}
		return
	}
	hash := p.Hash([]byte(key))
	if seq <= s.Cutoffs["*"] || seq <= s.Cutoffs[hash] {
		return
	}
	if len(s.Cutoffs) >= Limit && s.Cutoffs[hash] == 0 {
		// Folding the highest boundary into '*' never reopens an old write.
		for _, prior := range s.Cutoffs {
			seq = max(seq, prior)
		}
		s.Cutoffs = map[string]int64{"*": seq}
		return
	}
	if s.Cutoffs == nil {
		s.Cutoffs = map[string]int64{}
	}
	s.Cutoffs[hash] = seq
}

func (s *Policy) Forget(tx *gorm.DB, prefixes []string) error {
	s.LearnAfter = s.Sequence
	s.History++
	var facts []Fact
	if err := tx.Where(p.Fields{"uid": s.UID}).Find(&facts).Error; err != nil {
		return err
	}
	var ids []string
	for _, prefix := range prefixes {
		s.setCutoff(prefix, s.Sequence)
	}
	for _, f := range facts {
		for _, prefix := range prefixes {
			if prefix == "*" || f.Field == prefix || strings.HasPrefix(f.Field, prefix+".") {
				ids = append(ids, f.ID)
				break
			}
		}
	}
	// An unclassified utterance might contain the forgotten subject. Cancel
	// pending external extraction before sending any more old utterances.
	if err := tx.Where(p.Fields{"uid": s.UID, "kind": Learn}).Delete(&Job{}).Error; err != nil {
		return err
	}
	return retire(tx, s.UID, ids)
}

func (s Policy) Facts(db *gorm.DB) ([]Fact, error) {
	if !s.Enabled {
		return nil, nil
	}
	var out []Fact
	err := db.Where(p.Fields{"uid": s.UID, "epoch": s.Version}).Where(p.Gt("expires_at", p.Now())).
		Order(p.Desc("updated_at")).Order(p.Desc("fact_id")).Limit(Limit).Find(&out).Error
	if err != nil {
		return nil, err
	}
	return s.supported(db, out)
}

// Check independent evidence as well as the denormalized expiry. A partial
// restore or an orphan row must fail closed before a model or encoder call.
func (s Policy) supported(db *gorm.DB, rows []Fact) ([]Fact, error) {
	if len(rows) == 0 {
		return rows, nil
	}
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	ev, turns := Evidence{}.TableName(), SourceTurn{}.TableName()
	join := p.Join(clause.InnerJoin, SourceTurn{},
		p.Eq(p.Col(ev, "uid"), p.Col(turns, "uid")),
		p.Eq(p.Col(ev, "operation_id"), p.Col(turns, "operation_id")),
		p.Eq(p.Col(ev, "thread_id"), p.Col(turns, "thread_id")),
		p.Eq(p.Col(ev, "recorded_at"), p.Col(turns, "created_at")))
	var verified []string
	if err := db.Model(&Evidence{}).Clauses(clause.From{Joins: []clause.Join{join}}).Distinct("fact_id").
		Where(p.Eq(p.Col(ev, "uid"), s.UID)).Where(p.Fields{"fact_id": ids}).
		Where(p.Gt("recorded_at", p.Now()-Lifetime.Milliseconds())).Pluck("fact_id", &verified).Error; err != nil {
		return nil, err
	}
	if len(verified) == len(rows) {
		return rows, nil
	}
	live := make(map[string]bool, len(verified))
	for _, id := range verified {
		live[id] = true
	}
	return slices.DeleteFunc(rows, func(f Fact) bool { return !live[f.ID] }), nil
}

// Current validates only dependencies actually disclosed, including inherited
// ones. Concurrent addition of any unrelated fact cannot obsolete an answer.
func (s Policy) Current(db *gorm.DB, versions map[string]int64) (bool, error) {
	if len(versions) == 0 {
		return true, nil
	}
	if !s.Enabled || len(versions) > Limit {
		return false, nil
	}
	ids := make([]string, 0, len(versions))
	for id := range versions {
		ids = append(ids, id)
	}
	var rows []Fact
	if err := db.Select("fact_id", "version").Where(p.Fields{"uid": s.UID, "epoch": s.Version, "fact_id": ids}).
		Where(p.Gt("expires_at", p.Now())).Find(&rows).Error; err != nil {
		return false, err
	}
	if len(rows) != len(versions) {
		return false, nil
	}
	for _, f := range rows {
		if f.Version != versions[f.ID] {
			return false, nil
		}
	}
	linked, err := s.supported(db, rows)
	return len(linked) == len(rows), err
}
