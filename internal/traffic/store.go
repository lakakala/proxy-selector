package traffic

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"proxy-selector/internal/forward"
	"proxy-selector/internal/routing"
)

const (
	schemaVersion    = 1
	DefaultLimit     = 50
	MaxLimit         = 10000
	minTZOffsetSec   = -14 * 3600
	maxTZOffsetSec   = 14 * 3600
	secondsPerDay    = 86400
	sqliteBusyMillis = 5000
)

// ErrInvalidQuery indicates a caller supplied invalid query or delete parameters.
var ErrInvalidQuery = errors.New("invalid traffic query")

// DomainsQuery filters, groups, sorts, and paginates aggregated traffic by domain/IP.
type DomainsQuery struct {
	Since      *time.Time
	Until      *time.Time
	Domain     string
	Suffix     string
	OutputKey  string
	TargetType string // "", "all", "domain", "ip"
	ByOutput   bool
	Sort       string // "", "total", "download", "upload", "connections", "last_seen", "domain"
	Limit      int    // 0 returns up to MaxLimit rows
	Offset     int
}

// DomainEntry is an aggregated traffic record for one domain (or domain + output_key).
type DomainEntry struct {
	Domain        string
	OutputKey     string
	IsIP          bool
	UploadBytes   int64
	DownloadBytes int64
	TotalBytes    int64
	Connections   int64
	LastSeen      time.Time
}

// Summary contains totals across all rows matching a query (before limit/offset).
type Summary struct {
	UploadBytes   int64
	DownloadBytes int64
	TotalBytes    int64
	Connections   int64
	TotalEntries  int
}

// DomainsResult is returned by QueryDomains.
type DomainsResult struct {
	ByOutput bool
	Summary  Summary
	Entries  []DomainEntry
}

// BucketsQuery filters and groups traffic into hourly or daily time-series buckets.
type BucketsQuery struct {
	Since          *time.Time
	Until          *time.Time
	Domain         string
	Suffix         string
	OutputKey      string
	TargetType     string // "", "all", "domain", "ip"
	Granularity    string // "", "hour", "day"
	TZOffsetSecond int
}

// BucketEntry is one time-series bucket returned by QueryBuckets.
type BucketEntry struct {
	BucketStart   time.Time
	UploadBytes   int64
	DownloadBytes int64
	TotalBytes    int64
	Connections   int64
}

// BucketsResult is returned by QueryBuckets.
type BucketsResult struct {
	Granularity string
	Summary     Summary
	Buckets     []BucketEntry
}

// DeleteFilter specifies which historical traffic rows to remove.
type DeleteFilter struct {
	Before    *time.Time
	Domain    string
	OutputKey string
	All       bool
}

type bucketKey struct {
	bucketStart int64
	key         forward.TrafficKey
}

type bucketDelta struct {
	uploadBytes   int64
	downloadBytes int64
	connections   int64
	lastSeen      int64
}

type store struct {
	db   *sql.DB
	path string
}

func openStore(dbPath string) (*store, error) {
	dbPath = filepath.Clean(strings.TrimSpace(dbPath))
	if dbPath == "" || dbPath == "." {
		return nil, errors.New("traffic database path must be non-empty")
	}
	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create traffic database directory %q: %w", dir, err)
	}
	_, statErr := os.Stat(dbPath)
	existed := statErr == nil

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open traffic database %q: %w", dbPath, err)
	}
	// Single connection keeps connection-scoped PRAGMAs consistent and prevents
	// intra-process SQLITE_BUSY contention between background flushes and reads.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)

	s := &store{db: db, path: dbPath}
	if err := s.init(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	if !existed {
		_ = os.Chmod(dbPath, 0o640)
	}
	return s, nil
}

func (s *store) init(ctx context.Context) error {
	pragmas := []string{
		fmt.Sprintf("PRAGMA busy_timeout = %d", sqliteBusyMillis),
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = NORMAL",
		"PRAGMA temp_store = MEMORY",
	}
	for _, stmt := range pragmas {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("apply sqlite pragma %q: %w", stmt, err)
		}
	}

	var currentVersion int
	if err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&currentVersion); err != nil {
		return fmt.Errorf("read traffic database schema version: %w", err)
	}
	if currentVersion > schemaVersion {
		return fmt.Errorf("traffic database schema version %d is newer than supported version %d", currentVersion, schemaVersion)
	}
	if currentVersion == 0 {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin traffic schema migration: %w", err)
		}
		defer func() { _ = tx.Rollback() }()

		stmts := []string{
			`CREATE TABLE IF NOT EXISTS domain_traffic_hourly (
				bucket_start   INTEGER NOT NULL,
				domain         TEXT    NOT NULL,
				output_key     TEXT    NOT NULL,
				is_ip          INTEGER NOT NULL DEFAULT 0,
				upload_bytes   INTEGER NOT NULL DEFAULT 0,
				download_bytes INTEGER NOT NULL DEFAULT 0,
				connections    INTEGER NOT NULL DEFAULT 0,
				last_seen      INTEGER NOT NULL,
				PRIMARY KEY (bucket_start, domain, output_key)
			) WITHOUT ROWID`,
			`CREATE INDEX IF NOT EXISTS idx_domain_traffic_domain_bucket
				ON domain_traffic_hourly (domain, bucket_start)`,
			`CREATE INDEX IF NOT EXISTS idx_domain_traffic_output_bucket
				ON domain_traffic_hourly (output_key, bucket_start)`,
			fmt.Sprintf("PRAGMA user_version = %d", schemaVersion),
		}
		for _, stmt := range stmts {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("initialize traffic database schema: %w", err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit traffic schema migration: %w", err)
		}
	}
	return nil
}

func (s *store) upsertBatch(ctx context.Context, batch map[bucketKey]bucketDelta) error {
	if len(batch) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin traffic flush transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO domain_traffic_hourly (
			bucket_start, domain, output_key, is_ip,
			upload_bytes, download_bytes, connections, last_seen
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(bucket_start, domain, output_key) DO UPDATE SET
			upload_bytes   = upload_bytes   + excluded.upload_bytes,
			download_bytes = download_bytes + excluded.download_bytes,
			connections    = connections    + excluded.connections,
			last_seen      = MAX(last_seen, excluded.last_seen),
			is_ip          = excluded.is_ip
	`)
	if err != nil {
		return fmt.Errorf("prepare traffic upsert: %w", err)
	}
	defer stmt.Close()

	for k, d := range batch {
		if d.uploadBytes == 0 && d.downloadBytes == 0 && d.connections == 0 {
			continue
		}
		isIP := 0
		if k.key.IsIP {
			isIP = 1
		}
		if _, err := stmt.ExecContext(ctx,
			k.bucketStart,
			k.key.Domain,
			k.key.OutputKey,
			isIP,
			d.uploadBytes,
			d.downloadBytes,
			d.connections,
			d.lastSeen,
		); err != nil {
			return fmt.Errorf("upsert traffic record (%s, %s): %w", k.key.Domain, k.key.OutputKey, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit traffic flush transaction: %w", err)
	}
	return nil
}

func (s *store) queryDomains(ctx context.Context, q DomainsQuery) (DomainsResult, error) {
	if q.Limit < 0 {
		return DomainsResult{}, fmt.Errorf("%w: limit must be non-negative", ErrInvalidQuery)
	}
	if q.Offset < 0 {
		return DomainsResult{}, fmt.Errorf("%w: offset must be non-negative", ErrInvalidQuery)
	}
	limit := q.Limit
	if limit == 0 || limit > MaxLimit {
		limit = MaxLimit
	}

	whereSQL, args, err := buildFilterWhere(q.Since, q.Until, q.Domain, q.Suffix, q.OutputKey, q.TargetType)
	if err != nil {
		return DomainsResult{}, err
	}
	orderSQL, err := buildOrderClause(q.Sort, q.ByOutput)
	if err != nil {
		return DomainsResult{}, err
	}

	groupCols := "domain"
	selectOutput := "'' AS output_key"
	if q.ByOutput {
		groupCols = "domain, output_key"
		selectOutput = "output_key"
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return DomainsResult{}, fmt.Errorf("begin traffic domains query: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	summarySQL := fmt.Sprintf(`
		SELECT
			COALESCE(SUM(upload_bytes), 0),
			COALESCE(SUM(download_bytes), 0),
			COALESCE(SUM(upload_bytes + download_bytes), 0),
			COALESCE(SUM(connections), 0),
			COUNT(*)
		FROM (
			SELECT
				SUM(upload_bytes) AS upload_bytes,
				SUM(download_bytes) AS download_bytes,
				SUM(connections) AS connections
			FROM domain_traffic_hourly
			%s
			GROUP BY %s
		)
	`, whereSQL, groupCols)

	var summary Summary
	if err := tx.QueryRowContext(ctx, summarySQL, args...).Scan(
		&summary.UploadBytes,
		&summary.DownloadBytes,
		&summary.TotalBytes,
		&summary.Connections,
		&summary.TotalEntries,
	); err != nil {
		return DomainsResult{}, fmt.Errorf("query traffic summary: %w", err)
	}

	dataSQL := fmt.Sprintf(`
		SELECT
			domain,
			%s,
			MAX(is_ip) AS is_ip,
			SUM(upload_bytes) AS upload_bytes,
			SUM(download_bytes) AS download_bytes,
			SUM(upload_bytes + download_bytes) AS total_bytes,
			SUM(connections) AS connections,
			MAX(last_seen) AS last_seen
		FROM domain_traffic_hourly
		%s
		GROUP BY %s
		ORDER BY %s
		LIMIT ? OFFSET ?
	`, selectOutput, whereSQL, groupCols, orderSQL)

	dataArgs := append(append([]any{}, args...), limit, q.Offset)
	rows, err := tx.QueryContext(ctx, dataSQL, dataArgs...)
	if err != nil {
		return DomainsResult{}, fmt.Errorf("query domain traffic: %w", err)
	}
	defer rows.Close()

	entries := make([]DomainEntry, 0)
	for rows.Next() {
		var entry DomainEntry
		var isIP int
		var lastSeenUnix int64
		if err := rows.Scan(
			&entry.Domain,
			&entry.OutputKey,
			&isIP,
			&entry.UploadBytes,
			&entry.DownloadBytes,
			&entry.TotalBytes,
			&entry.Connections,
			&lastSeenUnix,
		); err != nil {
			return DomainsResult{}, fmt.Errorf("scan domain traffic row: %w", err)
		}
		entry.IsIP = isIP != 0
		if lastSeenUnix > 0 {
			entry.LastSeen = time.Unix(lastSeenUnix, 0).UTC()
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return DomainsResult{}, fmt.Errorf("iterate domain traffic rows: %w", err)
	}

	return DomainsResult{
		ByOutput: q.ByOutput,
		Summary:  summary,
		Entries:  entries,
	}, nil
}

func (s *store) queryBuckets(ctx context.Context, q BucketsQuery) (BucketsResult, error) {
	granularity := strings.ToLower(strings.TrimSpace(q.Granularity))
	if granularity == "" {
		granularity = "hour"
	}
	if granularity != "hour" && granularity != "day" {
		return BucketsResult{}, fmt.Errorf("%w: granularity must be hour or day, got %q", ErrInvalidQuery, q.Granularity)
	}
	if q.TZOffsetSecond < minTZOffsetSec || q.TZOffsetSecond > maxTZOffsetSec {
		return BucketsResult{}, fmt.Errorf("%w: tz_offset must be between %d and %d seconds", ErrInvalidQuery, minTZOffsetSec, maxTZOffsetSec)
	}

	whereSQL, whereArgs, err := buildFilterWhere(q.Since, q.Until, q.Domain, q.Suffix, q.OutputKey, q.TargetType)
	if err != nil {
		return BucketsResult{}, err
	}

	var selectBucket string
	var args []any
	if granularity == "day" {
		selectBucket = fmt.Sprintf("((bucket_start + ?) / %d) * %d - ? AS bucket_ts", secondsPerDay, secondsPerDay)
		args = append(args, q.TZOffsetSecond, q.TZOffsetSecond)
	} else {
		selectBucket = "bucket_start AS bucket_ts"
	}
	args = append(args, whereArgs...)

	querySQL := fmt.Sprintf(`
		SELECT
			%s,
			SUM(upload_bytes) AS upload_bytes,
			SUM(download_bytes) AS download_bytes,
			SUM(upload_bytes + download_bytes) AS total_bytes,
			SUM(connections) AS connections
		FROM domain_traffic_hourly
		%s
		GROUP BY bucket_ts
		ORDER BY bucket_ts ASC
	`, selectBucket, whereSQL)

	rows, err := s.db.QueryContext(ctx, querySQL, args...)
	if err != nil {
		return BucketsResult{}, fmt.Errorf("query traffic buckets: %w", err)
	}
	defer rows.Close()

	buckets := make([]BucketEntry, 0)
	var summary Summary
	for rows.Next() {
		var entry BucketEntry
		var bucketUnix int64
		if err := rows.Scan(
			&bucketUnix,
			&entry.UploadBytes,
			&entry.DownloadBytes,
			&entry.TotalBytes,
			&entry.Connections,
		); err != nil {
			return BucketsResult{}, fmt.Errorf("scan traffic bucket row: %w", err)
		}
		entry.BucketStart = time.Unix(bucketUnix, 0).UTC()
		buckets = append(buckets, entry)
		summary.UploadBytes += entry.UploadBytes
		summary.DownloadBytes += entry.DownloadBytes
		summary.TotalBytes += entry.TotalBytes
		summary.Connections += entry.Connections
	}
	if err := rows.Err(); err != nil {
		return BucketsResult{}, fmt.Errorf("iterate traffic bucket rows: %w", err)
	}
	summary.TotalEntries = len(buckets)

	return BucketsResult{
		Granularity: granularity,
		Summary:     summary,
		Buckets:     buckets,
	}, nil
}

func (s *store) delete(ctx context.Context, f DeleteFilter) (int64, error) {
	hasFilter := f.Before != nil || strings.TrimSpace(f.Domain) != "" || strings.TrimSpace(f.OutputKey) != ""
	if f.All && hasFilter {
		return 0, fmt.Errorf("%w: all=true cannot be combined with before, domain, or output filters", ErrInvalidQuery)
	}
	if !f.All && !hasFilter {
		return 0, fmt.Errorf("%w: specify all=true or at least one of before, domain, or output", ErrInvalidQuery)
	}

	var clauses []string
	var args []any
	if f.Before != nil {
		clauses = append(clauses, "bucket_start < ?")
		args = append(args, truncateHour(f.Before.UTC()).Unix())
	}
	if domain := normalizeTargetFilter(f.Domain); domain != "" {
		clauses = append(clauses, "domain = ?")
		args = append(args, domain)
	}
	if output := strings.TrimSpace(f.OutputKey); output != "" {
		clauses = append(clauses, "output_key = ?")
		args = append(args, output)
	}

	querySQL := "DELETE FROM domain_traffic_hourly"
	if len(clauses) > 0 {
		querySQL += " WHERE " + strings.Join(clauses, " AND ")
	}
	res, err := s.db.ExecContext(ctx, querySQL, args...)
	if err != nil {
		return 0, fmt.Errorf("delete traffic records: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count deleted traffic records: %w", err)
	}
	return affected, nil
}

func (s *store) pruneBefore(ctx context.Context, cutoffUnix int64) (int64, error) {
	res, err := s.db.ExecContext(ctx, "DELETE FROM domain_traffic_hourly WHERE bucket_start < ?", cutoffUnix)
	if err != nil {
		return 0, fmt.Errorf("prune traffic records: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count pruned traffic records: %w", err)
	}
	return affected, nil
}

func (s *store) close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = s.db.ExecContext(ctx, "PRAGMA optimize")
	return s.db.Close()
}

func buildFilterWhere(since, until *time.Time, domain, suffix, outputKey, targetType string) (string, []any, error) {
	if since != nil && until != nil && !until.After(*since) {
		return "", nil, fmt.Errorf("%w: until must be after since", ErrInvalidQuery)
	}
	var clauses []string
	var args []any

	if since != nil {
		clauses = append(clauses, "bucket_start >= ?")
		args = append(args, truncateHour(since.UTC()).Unix())
	}
	if until != nil {
		clauses = append(clauses, "bucket_start < ?")
		args = append(args, until.UTC().Unix())
	}
	if norm := normalizeTargetFilter(domain); norm != "" {
		clauses = append(clauses, "domain = ?")
		args = append(args, norm)
	}
	if rawSuffix := strings.TrimSpace(suffix); rawSuffix != "" {
		normSuffix := strings.TrimPrefix(routing.NormalizeDomain(rawSuffix), ".")
		if normSuffix == "" {
			return "", nil, fmt.Errorf("%w: invalid domain suffix %q", ErrInvalidQuery, suffix)
		}
		clauses = append(clauses, `(is_ip = 0 AND (domain = ? OR domain LIKE ? ESCAPE '\'))`)
		args = append(args, normSuffix, "%."+escapeLike(normSuffix))
	}
	if output := strings.TrimSpace(outputKey); output != "" {
		clauses = append(clauses, "output_key = ?")
		args = append(args, output)
	}
	switch strings.ToLower(strings.TrimSpace(targetType)) {
	case "", "all":
	case "domain":
		clauses = append(clauses, "is_ip = 0")
	case "ip":
		clauses = append(clauses, "is_ip = 1")
	default:
		return "", nil, fmt.Errorf("%w: target_type must be all, domain, or ip, got %q", ErrInvalidQuery, targetType)
	}

	if len(clauses) == 0 {
		return "", nil, nil
	}
	return "WHERE " + strings.Join(clauses, " AND "), args, nil
}

func buildOrderClause(sortBy string, byOutput bool) (string, error) {
	tieBreak := "domain ASC"
	if byOutput {
		tieBreak = "domain ASC, output_key ASC"
	}
	switch strings.ToLower(strings.TrimSpace(sortBy)) {
	case "", "total":
		return "total_bytes DESC, download_bytes DESC, " + tieBreak, nil
	case "download":
		return "download_bytes DESC, total_bytes DESC, " + tieBreak, nil
	case "upload":
		return "upload_bytes DESC, total_bytes DESC, " + tieBreak, nil
	case "connections", "conns":
		return "connections DESC, total_bytes DESC, " + tieBreak, nil
	case "last_seen", "last-seen":
		return "last_seen DESC, total_bytes DESC, " + tieBreak, nil
	case "domain":
		return tieBreak, nil
	default:
		return "", fmt.Errorf("%w: sort must be total, download, upload, connections, last_seen, or domain, got %q", ErrInvalidQuery, sortBy)
	}
}

func normalizeTargetFilter(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if ip, err := netip.ParseAddr(strings.Trim(trimmed, "[]")); err == nil {
		return ip.Unmap().WithZone("").String()
	}
	return routing.NormalizeDomain(trimmed)
}

func escapeLike(s string) string {
	replacer := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return replacer.Replace(s)
}

func truncateHour(t time.Time) time.Time {
	return t.UTC().Truncate(time.Hour)
}
