package main

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"proxy-selector/internal/control"
)

func formatStatus(w io.Writer, s control.StatusResponse) error {
	fmt.Fprintf(w, "Version:            %s\n", fallback(s.Version, "-"))
	fmt.Fprintf(w, "PID:                %d\n", s.PID)
	fmt.Fprintf(w, "Uptime:             %s (started %s)\n", fallback(s.Uptime, "-"), s.StartedAt.Local().Format(time.RFC3339))
	if s.ConfigPath != "" {
		fmt.Fprintf(w, "Config:             %s\n", s.ConfigPath)
	}
	fmt.Fprintf(w, "Log:                level=%s format=%s\n", fallback(s.LogLevel, "-"), fallback(s.LogFormat, "-"))
	fmt.Fprintf(w, "Control Socket:     %s\n", fallback(s.ControlSocket, "-"))
	fmt.Fprintf(w, "Active Connections: %d\n", s.ActiveConnections)
	if s.TrafficStats != nil && s.TrafficStats.Enabled {
		retention := "forever"
		if s.TrafficStats.RetentionDays > 0 {
			retention = fmt.Sprintf("%dd", s.TrafficStats.RetentionDays)
		}
		fmt.Fprintf(w, "Traffic Stats:      enabled (%s, retention=%s, flush=%s)\n",
			fallback(s.TrafficStats.Database, "-"),
			retention,
			fallback(s.TrafficStats.FlushInterval, "-"),
		)
	}

	if len(s.Inputs) > 0 {
		fmt.Fprintln(w, "\nInputs:")
		tw := newTabWriter(w)
		hasState := false
		for _, in := range s.Inputs {
			if in.State != "" || in.Error != "" {
				hasState = true
				break
			}
		}
		if hasState {
			fmt.Fprintln(tw, "  GROUP\tTYPE\tADDRESS\tSTATE\tERROR")
			for _, in := range s.Inputs {
				fmt.Fprintf(tw, "  %d\t%s\t%s\t%s\t%s\n", in.Group, in.Type, in.Address, fallback(in.State, "-"), fallback(in.Error, "-"))
			}
		} else {
			fmt.Fprintln(tw, "  GROUP\tTYPE\tADDRESS")
			for _, in := range s.Inputs {
				fmt.Fprintf(tw, "  %d\t%s\t%s\n", in.Group, in.Type, in.Address)
			}
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}

	if s.ProbeServer != nil {
		fmt.Fprintln(w, "\nProbe Server:")
		fmt.Fprintf(w, "  Address: %s (max_conns=%d, max_dl=%s/%s, max_ul=%s/%s, idle=%s)\n",
			s.ProbeServer.Address,
			s.ProbeServer.MaxConns,
			s.ProbeServer.MaxDownloadBytes,
			s.ProbeServer.MaxDownloadDuration,
			s.ProbeServer.MaxUploadBytes,
			s.ProbeServer.MaxUploadDuration,
			s.ProbeServer.IdleTimeout,
		)
	}

	if len(s.Outputs) > 0 {
		fmt.Fprintln(w, "\nOutputs:")
		if err := formatOutputsIndented(w, s.Outputs, "  "); err != nil {
			return err
		}
	}

	if len(s.Geodata) > 0 {
		fmt.Fprintln(w, "\nGeodata:")
		tw := newTabWriter(w)
		fmt.Fprintln(tw, "  DATASET\tUPDATED\tERROR\tPATH")
		for _, g := range s.Geodata {
			fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\n", g.Name, formatTimePtr(g.UpdatedAt), fallback(g.LastError, "-"), g.Path)
		}
		if err := tw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func formatOutputs(w io.Writer, outputs []control.OutputStatus) error {
	if len(outputs) == 0 {
		_, err := fmt.Fprintln(w, "No outputs configured.")
		return err
	}
	return formatOutputsIndented(w, outputs, "")
}

func formatOutputsIndented(w io.Writer, outputs []control.OutputStatus, indent string) error {
	tw := newTabWriter(w)
	fmt.Fprintf(tw, "%sKEY\tTYPE\tSTRATEGY\tNODES\tTCP OK\tUDP OK\tBEST TCP\tBEST BW\tSTATE\tLAST PROBE\tDETOUR/REFS\n", indent)
	for _, o := range outputs {
		tcpOK := "-"
		udpOK := "-"
		state := "-"
		if o.Strategy != "" {
			tcpOK = fmt.Sprintf("%d/%d", o.TCPHealthy, o.NodeCount)
			if o.UDPEnabled {
				udpOK = fmt.Sprintf("%d/%d", o.UDPHealthy, o.NodeCount)
			}
			switch {
			case o.Probing:
				state = fmt.Sprintf("probing(#%d)", o.Rounds+1)
			case o.Queued:
				state = fmt.Sprintf("queued(#%d)", o.Rounds)
			default:
				state = fmt.Sprintf("idle(#%d)", o.Rounds)
			}
		}
		bestTCP := "-"
		if o.BestTCPNode != "" {
			bestTCP = fmt.Sprintf("%s (%.1fms)", o.BestTCPNode, o.BestTCPLatencyMS)
		}
		bestBW := "-"
		if o.BestDownloadNode != "" && o.BestDownloadBytesPerSec > 0 {
			bestBW = fmt.Sprintf("%s (%s)", o.BestDownloadNode, formatBandwidth(o.BestDownloadBytesPerSec))
		}
		relation := "-"
		if o.Detour != "" {
			relation = "detour:" + o.Detour
		} else if len(o.References) > 0 {
			relation = "refs:" + strings.Join(o.References, ",")
		}
		fmt.Fprintf(tw, "%s%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			indent,
			o.Key,
			o.Type,
			fallback(o.Strategy, "-"),
			o.NodeCount,
			tcpOK,
			udpOK,
			bestTCP,
			bestBW,
			state,
			formatTimePtr(o.LastRoundEnd),
			relation,
		)
	}
	return tw.Flush()
}

func formatNodes(w io.Writer, nodes []control.NodeStatus, includeHistory bool) error {
	if len(nodes) == 0 {
		_, err := fmt.Fprintln(w, "No nodes available.")
		return err
	}
	tw := newTabWriter(w)
	fmt.Fprintln(tw, "OUTPUT\tNODE\tTYPE\tENDPOINT\tTCP\tLATENCY\tJITTER\tDOWNLOAD\tUPLOAD\tUDP\tFAILS\tDETOUR")
	for _, n := range nodes {
		tcpState := "n/a"
		latency := "-"
		jitter := "-"
		dl := "-"
		ul := "-"
		fails := "-"
		if n.TCP != nil {
			tcpState = healthLabel(n.TCP)
			if n.TCP.LatencyMS > 0 {
				latency = fmt.Sprintf("%.1fms", n.TCP.LatencyMS)
			}
			if n.TCP.JitterMS > 0 {
				jitter = fmt.Sprintf("%.1fms", n.TCP.JitterMS)
			}
			if n.TCP.DownloadBytesPerSec > 0 {
				dl = formatBandwidth(n.TCP.DownloadBytesPerSec)
			}
			if n.TCP.UploadBytesPerSec > 0 {
				ul = formatBandwidth(n.TCP.UploadBytesPerSec)
			}
			fails = strconv.Itoa(n.TCP.FailedTimes)
		}
		udpState := "-"
		if n.UDP != nil {
			udpState = healthLabel(n.UDP)
			if n.UDP.Healthy && n.UDP.LatencyMS > 0 {
				udpState = fmt.Sprintf("%s (%.1fms)", udpState, n.UDP.LatencyMS)
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			n.OutputKey,
			n.Name,
			n.Type,
			fallback(n.Endpoint, "-"),
			tcpState,
			latency,
			jitter,
			dl,
			ul,
			udpState,
			fails,
			fallback(n.Detour, "-"),
		)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if !includeHistory {
		return nil
	}
	for _, n := range nodes {
		hasTCP := n.TCP != nil && len(n.TCP.History) > 0
		hasUDP := n.UDP != nil && len(n.UDP.History) > 0
		if !hasTCP && !hasUDP {
			continue
		}
		fmt.Fprintf(w, "\nHistory [%s / %s]:\n", n.OutputKey, n.Name)
		htw := newTabWriter(w)
		fmt.Fprintln(htw, "  PROTO\tTIME\tRESULT\tLATENCY\tJITTER\tDOWNLOAD\tUPLOAD")
		if hasTCP {
			for _, s := range n.TCP.History {
				writeHistoryRow(htw, "tcp", s)
			}
		}
		if hasUDP {
			for _, s := range n.UDP.History {
				writeHistoryRow(htw, "udp", s)
			}
		}
		if err := htw.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func writeHistoryRow(w io.Writer, proto string, s control.DelaySampleStatus) {
	res := "FAIL"
	if s.OK {
		res = "OK"
	}
	lat := "-"
	if s.LatencyMS > 0 {
		lat = fmt.Sprintf("%.1fms", s.LatencyMS)
	}
	jit := "-"
	if s.JitterMS > 0 {
		jit = fmt.Sprintf("%.1fms", s.JitterMS)
	}
	dl := "-"
	if s.DownloadBytesPerSec > 0 {
		dl = formatBandwidth(s.DownloadBytesPerSec)
	}
	ul := "-"
	if s.UploadBytesPerSec > 0 {
		ul = formatBandwidth(s.UploadBytesPerSec)
	}
	fmt.Fprintf(w, "  %s\t%s\t%s\t%s\t%s\t%s\t%s\n", proto, s.Time.Local().Format("15:04:05"), res, lat, jit, dl, ul)
}

func formatProbeResults(w io.Writer, results []control.OutputProbeTriggerResult) error {
	if len(results) == 0 {
		_, err := fmt.Fprintln(w, "No probed outputs configured.")
		return err
	}
	tw := newTabWriter(w)
	fmt.Fprintln(tw, "OUTPUT\tSTATUS\tROUNDS\tTCP OK\tUDP OK\tBEST TCP\tBEST BW\tERROR")
	for _, r := range results {
		bestTCP := "-"
		if r.BestTCPNode != "" {
			bestTCP = fmt.Sprintf("%s (%.1fms)", r.BestTCPNode, r.BestTCPLatencyMS)
		}
		bestBW := "-"
		if r.BestDownloadNode != "" && r.BestDownloadBytesPerSec > 0 {
			bestBW = fmt.Sprintf("%s (%s)", r.BestDownloadNode, formatBandwidth(r.BestDownloadBytesPerSec))
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d/%d\t%d/%d\t%s\t%s\t%s\n",
			r.OutputKey,
			r.Status,
			r.Rounds,
			r.TCPHealthy, r.NodeCount,
			r.UDPHealthy, r.NodeCount,
			bestTCP,
			bestBW,
			fallback(r.Error, "-"),
		)
	}
	return tw.Flush()
}

func formatSubscriptionRefresh(w io.Writer, results []control.SubscriptionRefreshResult) error {
	if len(results) == 0 {
		_, err := fmt.Fprintln(w, "No subscription outputs configured.")
		return err
	}
	tw := newTabWriter(w)
	fmt.Fprintln(tw, "OUTPUT\tNODES\tSKIPPED\tUPDATED\tERROR")
	for _, r := range results {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%s\t%s\n", r.OutputKey, r.Nodes, r.Skipped, formatTimePtr(r.UpdatedAt), fallback(r.Error, "-"))
	}
	return tw.Flush()
}

func formatGeodataRefresh(w io.Writer, results []control.GeodataRefreshResult) error {
	if len(results) == 0 {
		_, err := fmt.Fprintln(w, "No geodata datasets configured.")
		return err
	}
	tw := newTabWriter(w)
	fmt.Fprintln(tw, "DATASET\tUPDATED\tERROR\tPATH")
	for _, r := range results {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", r.Name, formatTimePtr(r.UpdatedAt), fallback(r.Error, "-"), r.Path)
	}
	return tw.Flush()
}

func formatConnections(w io.Writer, conns []control.ConnectionInfo) error {
	if len(conns) == 0 {
		_, err := fmt.Fprintln(w, "No active connections.")
		return err
	}
	tw := newTabWriter(w)
	fmt.Fprintln(tw, "ID\tPROTO\tINPUT\tSOURCE\tDESTINATION\tRULE\tOUTPUT\tNODE\tUP\tDOWN\tDURATION")
	for _, c := range conns {
		input := c.Input
		if c.InputProtocol != "" {
			input = fmt.Sprintf("%s(%s)", c.Input, c.InputProtocol)
		}
		if c.HTTPMethod != "" {
			input = fmt.Sprintf("%s/%s", input, c.HTTPMethod)
		}
		source := "-"
		if c.SourceIP != "" {
			if strings.Contains(c.SourceIP, ":") {
				source = fmt.Sprintf("[%s]:%d", c.SourceIP, c.SourcePort)
			} else {
				source = fmt.Sprintf("%s:%d", c.SourceIP, c.SourcePort)
			}
		}
		node := fallback(c.Node, "-")
		if len(c.DetourChain) > 1 {
			node = strings.Join(c.DetourChain, "->")
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			c.ID,
			c.Protocol,
			fallback(input, "-"),
			source,
			fallback(c.Destination, "-"),
			fallback(c.Rule, "-"),
			fallback(c.OutputKey, "-"),
			node,
			formatBytes(c.UploadBytes),
			formatBytes(c.DownloadBytes),
			fallback(c.Duration, "-"),
		)
	}
	return tw.Flush()
}

func formatClosedConnections(w io.Writer, resp control.CloseConnectionsResponse) error {
	if resp.Closed == 0 {
		_, err := fmt.Fprintln(w, "Closed 0 connections.")
		return err
	}
	parts := make([]string, len(resp.IDs))
	for i, id := range resp.IDs {
		parts[i] = strconv.FormatUint(id, 10)
	}
	_, err := fmt.Fprintf(w, "Closed %d connection(s): %s\n", resp.Closed, strings.Join(parts, ", "))
	return err
}

func formatTrafficDomains(w io.Writer, resp control.TrafficDomainsResponse) error {
	if len(resp.Entries) == 0 {
		_, err := fmt.Fprintln(w, "No traffic records found.")
		return err
	}
	tw := newTabWriter(w)
	if resp.ByOutput {
		fmt.Fprintln(tw, "DOMAIN\tOUTPUT\tTYPE\tUP\tDOWN\tTOTAL\tCONNS\tLAST SEEN")
	} else {
		fmt.Fprintln(tw, "DOMAIN\tTYPE\tUP\tDOWN\tTOTAL\tCONNS\tLAST SEEN")
	}
	for _, e := range resp.Entries {
		kind := "domain"
		if e.IsIP {
			kind = "ip"
		}
		var lastSeenPtr *time.Time
		if !e.LastSeen.IsZero() {
			ts := e.LastSeen
			lastSeenPtr = &ts
		}
		if resp.ByOutput {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
				e.Domain,
				fallback(e.OutputKey, "-"),
				kind,
				formatBytes(e.UploadBytes),
				formatBytes(e.DownloadBytes),
				formatBytes(e.TotalBytes),
				e.Connections,
				formatTimePtr(lastSeenPtr),
			)
		} else {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
				e.Domain,
				kind,
				formatBytes(e.UploadBytes),
				formatBytes(e.DownloadBytes),
				formatBytes(e.TotalBytes),
				e.Connections,
				formatTimePtr(lastSeenPtr),
			)
		}
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprintf(w, "\nTotal: %d/%d entries | up=%s down=%s total=%s conns=%d\n",
		len(resp.Entries),
		resp.Summary.TotalEntries,
		formatBytes(resp.Summary.UploadBytes),
		formatBytes(resp.Summary.DownloadBytes),
		formatBytes(resp.Summary.TotalBytes),
		resp.Summary.Connections,
	)
	return err
}

func formatTrafficBuckets(w io.Writer, resp control.TrafficBucketsResponse) error {
	if len(resp.Buckets) == 0 {
		_, err := fmt.Fprintln(w, "No traffic records found.")
		return err
	}
	tw := newTabWriter(w)
	fmt.Fprintln(tw, "BUCKET\tUP\tDOWN\tTOTAL\tCONNS")
	layout := "2006-01-02 15:04"
	if resp.Granularity == "day" {
		layout = "2006-01-02"
	}
	for _, b := range resp.Buckets {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\n",
			b.BucketStart.Local().Format(layout),
			formatBytes(b.UploadBytes),
			formatBytes(b.DownloadBytes),
			formatBytes(b.TotalBytes),
			b.Connections,
		)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprintf(w, "\nTotal: %d bucket(s) | up=%s down=%s total=%s conns=%d\n",
		len(resp.Buckets),
		formatBytes(resp.Summary.UploadBytes),
		formatBytes(resp.Summary.DownloadBytes),
		formatBytes(resp.Summary.TotalBytes),
		resp.Summary.Connections,
	)
	return err
}

func formatTrafficDeleted(w io.Writer, resp control.TrafficDeleteResponse) error {
	_, err := fmt.Fprintf(w, "Deleted %d traffic bucket row(s).\n", resp.DeletedRows)
	return err
}

func newTabWriter(w io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
}

func healthLabel(h *control.ProtocolHealthStatus) string {
	if !h.Tested {
		return "untested"
	}
	if !h.Healthy {
		return "down"
	}
	if !h.Eligible {
		return "filtered"
	}
	return "up"
}

func fallback(v, def string) string {
	if strings.TrimSpace(v) == "" {
		return def
	}
	return v
}

func formatTimePtr(t *time.Time) string {
	if t == nil || t.IsZero() {
		return "-"
	}
	ago := time.Since(*t)
	if ago < 0 {
		ago = 0
	}
	switch {
	case ago < time.Minute:
		return fmt.Sprintf("%ds ago", int(ago.Seconds()))
	case ago < time.Hour:
		return fmt.Sprintf("%dm ago", int(ago.Minutes()))
	case ago < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(ago.Hours()))
	default:
		return t.Local().Format("2006-01-02 15:04")
	}
}

func formatBytes(n int64) string {
	if n < 0 {
		n = 0
	}
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
		tib = 1024 * gib
	)
	switch {
	case n >= tib:
		return fmt.Sprintf("%.2fTiB", float64(n)/tib)
	case n >= gib:
		return fmt.Sprintf("%.2fGiB", float64(n)/gib)
	case n >= mib:
		return fmt.Sprintf("%.2fMiB", float64(n)/mib)
	case n >= kib:
		return fmt.Sprintf("%.1fKiB", float64(n)/kib)
	default:
		return fmt.Sprintf("%dB", n)
	}
}

func formatBandwidth(bytesPerSec uint64) string {
	bitsPerSec := float64(bytesPerSec) * 8
	switch {
	case bitsPerSec >= 1e9:
		return fmt.Sprintf("%.2fGbps", bitsPerSec/1e9)
	case bitsPerSec >= 1e6:
		return fmt.Sprintf("%.1fMbps", bitsPerSec/1e6)
	case bitsPerSec >= 1e3:
		return fmt.Sprintf("%.1fKbps", bitsPerSec/1e3)
	default:
		return fmt.Sprintf("%dB/s", bytesPerSec)
	}
}
