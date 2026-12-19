package platform

import (
	"time"

	"gorm.io/gorm"
)

// TakeQuota enforces fixed-window quotas across replicas without a Redis dependency.
// Keys are hashed so login identifiers and network addresses aren't retained.
func TakeQuota(tx *gorm.DB, key string, window time.Duration, limit int) error {
	k := Hash([]byte(key))
	now := Now()
	if err := InsertOnce(tx, &Quota{Bucket: k, UntilMS: now + window.Milliseconds()}); err != nil {
		return err
	}
	var quota Quota
	if err := Lock(tx).Where(Fields{"bucket": k}).Take(&quota).Error; err != nil {
		return err
	}
	if quota.UntilMS <= now {
		quota.Used = 0
		quota.UntilMS = now + window.Milliseconds()
	}
	if int(quota.Used) >= limit {
		return Limited
	}
	return tx.Model(&quota).Updates(Fields{"used": quota.Used + 1, "until_ms": quota.UntilMS}).Error
}
