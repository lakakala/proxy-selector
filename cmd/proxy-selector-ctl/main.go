package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"proxy-selector/internal/control"
)

var version = "dev"

const (
	defaultReadTimeout   = 30 * time.Second
	defaultActionTimeout = 2 * time.Minute
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

type globalOpts struct {
	socket  string
	config  string
	timeout time.Duration
	asJSON  bool
}

func runCLI(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var opts globalOpts
	var showVersion bool
	var showHelp bool

	fs := flag.NewFlagSet("proxy-selector-ctl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { printUsage(stderr) }
	fs.StringVar(&opts.socket, "s", "", "control Unix socket path")
	fs.StringVar(&opts.socket, "socket", "", "control Unix socket path")
	fs.StringVar(&opts.config, "c", "", "YAML configuration file to resolve control socket")
	fs.StringVar(&opts.config, "config", "", "YAML configuration file to resolve control socket")
	fs.DurationVar(&opts.timeout, "t", 0, "request timeout (e.g. 30s, 2m)")
	fs.DurationVar(&opts.timeout, "timeout", 0, "request timeout (e.g. 30s, 2m)")
	fs.BoolVar(&opts.asJSON, "json", false, "output raw JSON")
	fs.BoolVar(&showVersion, "version", false, "print version and exit")
	fs.BoolVar(&showHelp, "h", false, "show help")
	fs.BoolVar(&showHelp, "help", false, "show help")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if showVersion {
		_, err := fmt.Fprintln(stdout, version)
		return err
	}
	rest := fs.Args()
	if showHelp || len(rest) == 0 {
		printUsage(stdout)
		if len(rest) == 0 && !showHelp {
			return errors.New("a subcommand is required")
		}
		return nil
	}

	sub := rest[0]
	subArgs := rest[1:]
	switch sub {
	case "version":
		_, err := fmt.Fprintln(stdout, version)
		return err
	case "help":
		printUsage(stdout)
		return nil
	case "status":
		return runStatus(ctx, opts, subArgs, stdout, stderr)
	case "outputs", "out":
		return runOutputs(ctx, opts, subArgs, stdout, stderr)
	case "nodes":
		return runNodes(ctx, opts, subArgs, stdout, stderr)
	case "probe":
		return runProbe(ctx, opts, subArgs, stdout, stderr)
	case "refresh":
		return runRefresh(ctx, opts, subArgs, stdout, stderr)
	case "conns", "connections", "conn":
		return runConns(ctx, opts, subArgs, stdout, stderr)
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", sub)
	}
}

func newControlClient(opts globalOpts, defaultTimeout time.Duration) (*control.Client, error) {
	sock, err := control.DiscoverSocket(opts.socket, opts.config)
	if err != nil {
		return nil, err
	}
	timeout := opts.timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return control.NewClient(sock, timeout), nil
}

func runStatus(ctx context.Context, opts globalOpts, args []string, stdout, stderr io.Writer) error {
	fs := newSubFlagSet("status", stderr, &opts)
	if err := fs.Parse(reorderFlags(args, commonValueFlags)); err != nil {
		return handleFlagErr(err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("status takes no arguments, got %v", fs.Args())
	}
	client, err := newControlClient(opts, defaultReadTimeout)
	if err != nil {
		return err
	}
	resp, err := client.Status(ctx)
	if err != nil {
		return err
	}
	if opts.asJSON {
		return writePrettyJSON(stdout, resp)
	}
	return formatStatus(stdout, resp)
}

func runOutputs(ctx context.Context, opts globalOpts, args []string, stdout, stderr io.Writer) error {
	fs := newSubFlagSet("outputs", stderr, &opts)
	if err := fs.Parse(reorderFlags(args, commonValueFlags)); err != nil {
		return handleFlagErr(err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("outputs takes no arguments, got %v", fs.Args())
	}
	client, err := newControlClient(opts, defaultReadTimeout)
	if err != nil {
		return err
	}
	resp, err := client.Outputs(ctx)
	if err != nil {
		return err
	}
	if opts.asJSON {
		return writePrettyJSON(stdout, resp)
	}
	return formatOutputs(stdout, resp.Outputs)
}

func runNodes(ctx context.Context, opts globalOpts, args []string, stdout, stderr io.Writer) error {
	var history bool
	fs := newSubFlagSet("nodes", stderr, &opts)
	fs.BoolVar(&history, "history", false, "include recent probe history samples")
	if err := fs.Parse(reorderFlags(args, commonValueFlags)); err != nil {
		return handleFlagErr(err)
	}
	if fs.NArg() > 1 {
		return errors.New("usage: proxy-selector-ctl nodes [output_key] [--history]")
	}
	outputKey := fs.Arg(0)
	client, err := newControlClient(opts, defaultReadTimeout)
	if err != nil {
		return err
	}
	resp, err := client.Nodes(ctx, outputKey, history)
	if err != nil {
		return err
	}
	if opts.asJSON {
		return writePrettyJSON(stdout, resp)
	}
	return formatNodes(stdout, resp.Nodes, history)
}

func runProbe(ctx context.Context, opts globalOpts, args []string, stdout, stderr io.Writer) error {
	var wait bool
	fs := newSubFlagSet("probe", stderr, &opts)
	fs.BoolVar(&wait, "wait", false, "wait for triggered probe round(s) to finish")
	if err := fs.Parse(reorderFlags(args, commonValueFlags)); err != nil {
		return handleFlagErr(err)
	}
	if fs.NArg() > 1 {
		return errors.New("usage: proxy-selector-ctl probe [output_key] [--wait]")
	}
	outputKey := fs.Arg(0)
	timeout := defaultReadTimeout
	if wait {
		timeout = defaultActionTimeout
	}
	client, err := newControlClient(opts, timeout)
	if err != nil {
		return err
	}
	resp, err := client.Probe(ctx, outputKey, wait)
	if err != nil {
		return err
	}
	if opts.asJSON {
		if err := writePrettyJSON(stdout, resp); err != nil {
			return err
		}
	} else {
		if err := formatProbeResults(stdout, resp.Results); err != nil {
			return err
		}
	}
	for _, r := range resp.Results {
		if r.Error != "" {
			return errors.New("one or more output probes failed")
		}
	}
	return nil
}

func runRefresh(ctx context.Context, opts globalOpts, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: proxy-selector-ctl refresh <subscriptions|geodata> [target]")
	}
	kind := args[0]
	rest := args[1:]
	fs := newSubFlagSet("refresh "+kind, stderr, &opts)
	if err := fs.Parse(reorderFlags(rest, commonValueFlags)); err != nil {
		return handleFlagErr(err)
	}
	if fs.NArg() > 1 {
		return fmt.Errorf("usage: proxy-selector-ctl refresh %s [target]", kind)
	}
	target := fs.Arg(0)
	client, err := newControlClient(opts, defaultActionTimeout)
	if err != nil {
		return err
	}
	switch kind {
	case "subscriptions", "subscription", "subs", "sub":
		resp, err := client.RefreshSubscriptions(ctx, target)
		if err != nil {
			return err
		}
		if opts.asJSON {
			if err := writePrettyJSON(stdout, resp); err != nil {
				return err
			}
		} else {
			if err := formatSubscriptionRefresh(stdout, resp.Results); err != nil {
				return err
			}
		}
		for _, r := range resp.Results {
			if r.Error != "" {
				return errors.New("one or more subscription refreshes failed")
			}
		}
		return nil
	case "geodata", "geo":
		resp, err := client.RefreshGeodata(ctx, target)
		if err != nil {
			return err
		}
		if opts.asJSON {
			if err := writePrettyJSON(stdout, resp); err != nil {
				return err
			}
		} else {
			if err := formatGeodataRefresh(stdout, resp.Results); err != nil {
				return err
			}
		}
		for _, r := range resp.Results {
			if r.Error != "" {
				return errors.New("one or more geodata refreshes failed")
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown refresh target %q (expected subscriptions or geodata)", kind)
	}
}

func runConns(ctx context.Context, opts globalOpts, args []string, stdout, stderr io.Writer) error {
	action := "list"
	rest := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "list", "ls":
			action = "list"
			rest = args[1:]
		case "close", "kill":
			action = "close"
			rest = args[1:]
		default:
			return fmt.Errorf("unknown conns subcommand %q (expected list or close)", args[0])
		}
	}

	var filter control.ConnectionFilter
	var closeAll bool
	fs := newSubFlagSet("conns "+action, stderr, &opts)
	fs.StringVar(&filter.Protocol, "protocol", "", "filter by protocol (tcp or udp)")
	fs.StringVar(&filter.Input, "input", "", "filter by input type or protocol")
	fs.StringVar(&filter.OutputKey, "output", "", "filter by output key")
	fs.StringVar(&filter.Node, "node", "", "filter by upstream node label")
	fs.StringVar(&filter.SourceIP, "source-ip", "", "filter by client source IP")
	fs.StringVar(&filter.Domain, "domain", "", "filter by target domain")
	if action == "close" {
		fs.BoolVar(&closeAll, "all", false, "close all active connections")
	}

	valueFlags := mergeSets(commonValueFlags, connFilterValueFlags)
	if err := fs.Parse(reorderFlags(rest, valueFlags)); err != nil {
		return handleFlagErr(err)
	}

	client, err := newControlClient(opts, defaultReadTimeout)
	if err != nil {
		return err
	}

	if action == "list" {
		if fs.NArg() > 0 {
			return fmt.Errorf("conns list takes no positional arguments, got %v", fs.Args())
		}
		resp, err := client.Connections(ctx, filter)
		if err != nil {
			return err
		}
		if opts.asJSON {
			return writePrettyJSON(stdout, resp)
		}
		return formatConnections(stdout, resp.Connections)
	}

	// action == "close"
	idArgs := fs.Args()
	if len(idArgs) > 0 && (closeAll || !filter.IsEmpty()) {
		return errors.New("conns close cannot combine explicit connection IDs with --all or filter flags")
	}
	if len(idArgs) == 0 && !closeAll && filter.IsEmpty() {
		return errors.New("usage: proxy-selector-ctl conns close <id...> | --all [--protocol ... --output ...]")
	}
	if len(idArgs) == 0 {
		resp, err := client.CloseConnections(ctx, closeAll, filter)
		if err != nil {
			return err
		}
		if opts.asJSON {
			return writePrettyJSON(stdout, resp)
		}
		return formatClosedConnections(stdout, resp)
	}

	var closedIDs []uint64
	var errs []string
	for _, raw := range idArgs {
		id, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || id == 0 {
			errs = append(errs, fmt.Sprintf("invalid connection id %q", raw))
			continue
		}
		res, err := client.CloseConnection(ctx, id)
		if err != nil {
			errs = append(errs, fmt.Sprintf("id %d: %v", id, err))
			continue
		}
		closedIDs = append(closedIDs, res.IDs...)
	}
	resp := control.CloseConnectionsResponse{Closed: len(closedIDs), IDs: closedIDs}
	if resp.IDs == nil {
		resp.IDs = []uint64{}
	}
	if opts.asJSON {
		if err := writePrettyJSON(stdout, resp); err != nil {
			return err
		}
	} else {
		if err := formatClosedConnections(stdout, resp); err != nil {
			return err
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func newSubFlagSet(name string, stderr io.Writer, opts *globalOpts) *flag.FlagSet {
	fs := flag.NewFlagSet("proxy-selector-ctl "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&opts.socket, "s", opts.socket, "control Unix socket path")
	fs.StringVar(&opts.socket, "socket", opts.socket, "control Unix socket path")
	fs.StringVar(&opts.config, "c", opts.config, "YAML configuration file")
	fs.StringVar(&opts.config, "config", opts.config, "YAML configuration file")
	fs.DurationVar(&opts.timeout, "t", opts.timeout, "request timeout")
	fs.DurationVar(&opts.timeout, "timeout", opts.timeout, "request timeout")
	fs.BoolVar(&opts.asJSON, "json", opts.asJSON, "output raw JSON")
	return fs
}

func handleFlagErr(err error) error {
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}

var commonValueFlags = map[string]bool{
	"s": true, "socket": true,
	"c": true, "config": true,
	"t": true, "timeout": true,
}

var connFilterValueFlags = map[string]bool{
	"protocol":  true,
	"input":     true,
	"output":    true,
	"node":      true,
	"source-ip": true,
	"domain":    true,
}

func mergeSets(a, b map[string]bool) map[string]bool {
	out := make(map[string]bool, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// reorderFlags moves flags appearing after positional arguments ahead of them so
// invocations like `nodes main --history --json` parse cleanly with Go's stdlib flag.
func reorderFlags(args []string, valueFlags map[string]bool) []string {
	flags := make([]string, 0, len(args))
	pos := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && len(arg) > 1 {
			flags = append(flags, arg)
			name := strings.TrimLeft(arg, "-")
			if !strings.Contains(name, "=") && valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, arg)
	}
	return append(flags, pos...)
}

func writePrettyJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `Usage:
  proxy-selector-ctl [global flags] <command> [arguments]

Global Flags:
  -s, --socket <path>     Control Unix socket path
  -c, --config <path>     Resolve control socket from YAML config file
  -t, --timeout <dur>     Request timeout (default 30s; 2m for probe --wait / refresh)
  --json                  Output raw JSON
  -version                Print version and exit

Socket Discovery Order:
  1. -s / --socket
  2. -c / --config
  3. PROXY_SELECTOR_SOCKET environment variable
  4. /var/lib/proxy-selector/control.sock, then ./data/control.sock

Commands:
  status                                           Show daemon overview, inputs, outputs, geodata, active connections
  outputs                                          List all outputs with strategy, health, and best nodes
  nodes [output_key] [--history]                   List nodes and probe metrics (optionally with probe history)
  probe [output_key] [--wait]                      Trigger immediate probe round(s)
  refresh subscriptions [output_key]               Trigger immediate subscription refresh (aliases: sub, subs)
  refresh geodata [dataset]                        Trigger immediate geodata refresh (alias: geo)
  conns [list] [filters...]                        List active TCP/UDP connections (aliases: connections, conn)
  conns close <id...> | --all [filters...]         Force-close active connections
  version                                          Print version and exit
  help                                             Show this help message

Connection Filters:
  --protocol <tcp|udp>  --input <type>  --output <key>  --node <name>  --source-ip <ip>  --domain <host>
`)
}
