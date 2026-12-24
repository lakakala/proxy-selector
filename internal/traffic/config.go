// Package traffic persists per-domain and literal-IP proxy traffic usage in SQLite.
package traffic

import "time"

const (
	DefaultDatabaseName  = "traffic.db"
	DefaultRetentionDays = 30
	DefaultFlushInterval = 10 * time.Second
)

// Config controls SQLite traffic statistics recording and retention.
type Config struct {
	Enabled       bool
	Database      string
	RetentionDays int
	FlushInterval time.Duration
}
