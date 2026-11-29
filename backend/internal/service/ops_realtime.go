package service

import "context"

// IsRealtimeMonitoringEnabled returns true when realtime ops features are enabled.
//
// This is a soft switch controlled by the DB setting `ops_realtime_monitoring_enabled`,
// and it is also gated by the hard switch/soft switch of overall ops monitoring.
func (s *OpsService) IsRealtimeMonitoringEnabled(ctx context.Context) bool {
	if !s.IsMonitoringEnabled(ctx) {
		return false
	}
	snapshot := s.runtimeSettings.Load()
	return snapshot == nil || snapshot.realtimeEnabled
}
