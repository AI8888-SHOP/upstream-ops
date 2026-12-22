package storage

import "time"

// GatewayPersistentCapabilityPolicy controls periodic GPT-6.3 Persistent capability probes.
// Existing groups default to off until an operator opts in.
type GatewayPersistentCapabilityPolicy struct {
	PersistentProbeEnabled         bool `gorm:"not null;default:false" json:"persistent_probe_enabled"`
	PersistentProbeIntervalMinutes int  `gorm:"not null;default:10" json:"persistent_probe_interval_minutes"`
}

// GatewayRoutePersistentCapability stores the last probe result for one route.
// Unsupported or stale routes remain schedulable as a fallback.
type GatewayRoutePersistentCapability struct {
	RouteID     uint       `gorm:"primaryKey;autoIncrement:false" json:"route_id"`
	ProbeModel  string     `gorm:"size:256;not null;default:''" json:"probe_model"`
	Supported   bool       `gorm:"not null;default:false" json:"supported"`
	Status      string     `gorm:"size:16;not null;default:'unknown'" json:"status"`
	StatusCode  int        `gorm:"not null;default:0" json:"status_code"`
	Reason      string     `gorm:"type:text" json:"reason,omitempty"`
	CheckedAt   *time.Time `json:"checked_at,omitempty"`
	NextProbeAt *time.Time `gorm:"index" json:"next_probe_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

func (GatewayRoutePersistentCapability) TableName() string {
	return "gateway_route_persistent_capabilities"
}
