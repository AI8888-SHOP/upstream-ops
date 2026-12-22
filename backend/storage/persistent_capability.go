package storage

import (
	"fmt"
	"time"
)

// PersistentCapabilityConfigKey invalidates a previous observation after a
// route's source, model policy, or mapping changes.
func PersistentCapabilityConfigKey(group *GatewayGroup, route *GatewayRoute, provider *GatewayProvider) string {
	// Reusing the existing hashed configuration signature keeps the rows compact
	// and includes all route/provider/source fields that alter the probe result.
	return GatewayCandyCheckConfigKey(group, route, provider)
}

func (r *GatewayRoutes) loadPersistentCapabilities(routes []GatewayRoute) error {
	if len(routes) == 0 {
		return nil
	}
	ids := make([]uint, 0, len(routes))
	for _, route := range routes {
		if route.ID > 0 {
			ids = append(ids, route.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	var states []GatewayRoutePersistentCapability
	if err := r.db.Where("route_id IN ?", ids).Find(&states).Error; err != nil {
		return err
	}
	byID := make(map[uint]*GatewayRoutePersistentCapability, len(states))
	for i := range states {
		state := states[i]
		byID[state.RouteID] = &state
	}
	for i := range routes {
		routes[i].PersistentCapability = byID[routes[i].ID]
	}
	return nil
}

// SavePersistentCapability records a probe result. NextProbeAt is computed from
// the group's configured interval. Only a definite verdict advances the normal
// interval; transient failures are similarly kept out of the priority verdict.
func (r *GatewayRoutes) SavePersistentCapability(routeID uint, model, verdict string, supported bool, status int, reason string, checkedAt time.Time, interval time.Duration) error {
	if r == nil || r.db == nil || routeID == 0 {
		return fmt.Errorf("route id is required")
	}
	if checkedAt.IsZero() {
		checkedAt = time.Now()
	}
	if interval < time.Minute {
		interval = time.Minute
	}
	next := checkedAt.Add(interval)
	item := GatewayRoutePersistentCapability{
		RouteID: routeID, ProbeModel: model, Status: verdict, Supported: supported, StatusCode: status,
		Reason: reason, CheckedAt: &checkedAt, NextProbeAt: &next,
	}
	var existing GatewayRoutePersistentCapability
	err := r.db.Where("route_id = ?", routeID).First(&existing).Error
	if err == nil {
		if verdict == "unknown" && (existing.Status == "supported" || existing.Status == "unsupported") {
			item.Status = existing.Status
			item.Supported = existing.Supported
		}
		item.CreatedAt = existing.CreatedAt
		err = r.db.Save(&item).Error
	} else {
		err = r.db.Create(&item).Error
	}
	if err == nil {
		r.readCaches.invalidateGatewayRoute(routeID)
	}
	return err
}

// ClearPersistentCapability removes a stored observation; the next automatic
// or manual probe will refresh it.
func (r *GatewayRoutes) ClearPersistentCapability(routeID uint) error {
	if r == nil || r.db == nil || routeID == 0 {
		return nil
	}
	if err := r.db.Where("route_id = ?", routeID).Delete(&GatewayRoutePersistentCapability{}).Error; err != nil {
		return err
	}
	r.readCaches.invalidateGatewayRoute(routeID)
	return nil
}

// ListPersistentProbeRoutes returns enabled routes for scheduled probes.
func (r *GatewayRoutes) ListPersistentProbeRoutes() ([]GatewayRoute, error) {
	var list []GatewayRoute
	if err := r.db.Where("enabled = ? AND rate_limit_auto_disabled = ?", true, false).Order("gateway_group_id ASC, id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	if err := r.loadPersistentCapabilities(list); err != nil {
		return nil, err
	}
	return list, nil
}

// ListPersistentProbeStates returns all stored observations for invalidation.
func (r *GatewayRoutes) ListPersistentProbeStates() ([]GatewayRoutePersistentCapability, error) {
	var rows []GatewayRoutePersistentCapability
	if err := r.db.Find(&rows).Error; err != nil {
		return nil, err
	}
	return rows, nil
}
