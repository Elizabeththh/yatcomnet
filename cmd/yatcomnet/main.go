package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Elizabeththh/yatcomnet/internal/console"
	"github.com/Elizabeththh/yatcomnet/internal/ycn"
)

func main() {
	level := slog.LevelInfo
	if os.Getenv("YATCOMNET_DEBUG") == "1" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("command failed", "error", err)
		os.Exit(1)
	}
}

func help() {
	fmt.Println(`YatComNet  private multi-source dataset distribution

  network init     Create a private CA and an IPFS Swarm Key
  network issue    Issue a member certificate
  tracker          Run a private task tracker
  publish          Import a file, publish its task and seed it
  fetch            Fetch, verify and write a task's file
  seed             Resume seeding a task from the local cache
  tasks            List published tasks
  status           Inspect a task and its online members
  dashboard        Run the local dashboard or four-node live demo
  kubo init        Create an isolated Kubo repo
  kubo daemon      Run the isolated Kubo daemon
  kubo id          Show the local Kubo identity
  kubo connect     Connect to an explicit private Kubo peer
  kubo restore     Retrieve a published CID via Bitswap and verify it

Use COMMAND -h for options.`)
}

func flags(name string) *flag.FlagSet {
	return flag.NewFlagSet(name, flag.ContinueOnError)
}

func parse(f *flag.FlagSet, args []string, required ...*string) error {
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	for _, value := range required {
		if *value == "" {
			f.Usage()
			return errors.New("missing required option")
		}
	}
	return nil
}

func printJSON(value any) error { return json.NewEncoder(os.Stdout).Encode(value) }

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		help()
		return nil
	}
	switch args[0] {
	case "network":
		return runNetwork(args[1:])
	case "tracker":
		f := flags("tracker")
		identity := f.String("identity", "", "member certificate directory")
		listen := f.String("listen", "127.0.0.1:9443", "tracker TCP listen address")
		data := f.String("data", "tracker-data", "directory for published manifests")
		if err := parse(f, args[1:], identity, data); err != nil {
			return err
		}
		id, err := ycn.LoadIdentity(*identity)
		if err != nil {
			return err
		}
		t, err := ycn.StartTracker(ctx, id, *listen, *data)
		if err != nil {
			return err
		}
		slog.Info("tracker listening", "url", t.URL)
		if err := printJSON(t); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	case "publish", "fetch", "seed", "tasks", "status":
		return runTask(ctx, args[0], args[1:])
	case "dashboard":
		return runDashboard(ctx, args[1:])
	case "kubo":
		return runKubo(ctx, args[1:])
	default:
		help()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runNetwork(args []string) error {
	if len(args) == 0 {
		return errors.New("expected network init or network issue")
	}
	f := flags("network " + args[0])
	authority := f.String("authority", "", "private CA directory")
	switch args[0] {
	case "init":
		if err := parse(f, args[1:], authority); err != nil {
			return err
		}
		return ycn.InitNetwork(*authority)
	case "issue":
		out := f.String("out", "", "new member certificate directory")
		name := f.String("name", "", "unique member name")
		hosts := f.String("hosts", "", "comma-separated DNS names or IP addresses")
		if err := parse(f, args[1:], authority, out, name, hosts); err != nil {
			return err
		}
		return ycn.IssueIdentity(*authority, *out, *name, strings.Split(*hosts, ","))
	default:
		return errors.New("expected network init or network issue")
	}
}

type trackerFlags struct{ address, identity, name *string }

func declareTracker(f *flag.FlagSet) trackerFlags {
	return trackerFlags{f.String("tracker", "https://127.0.0.1:9443", "private tracker URL"),
		f.String("identity", "", "member certificate directory"), f.String("tracker-name", "tracker", "expected Tracker certificate name")}
}

func (t trackerFlags) open() (ycn.Identity, *ycn.TrackerClient, error) {
	id, err := ycn.LoadIdentity(*t.identity)
	if err != nil {
		return id, nil, err
	}
	client, err := ycn.NewTrackerClient(*t.address, id, *t.name)
	return id, client, err
}

type nodeFlags struct {
	store, listen, host *string
	rate                *int64
}

func declareNode(f *flag.FlagSet) nodeFlags {
	return nodeFlags{f.String("store", "", "local content cache directory"),
		f.String("listen", "127.0.0.1:0", "peer TCP listen address"),
		f.String("host", "127.0.0.1", "advertised host matching the certificate SAN"),
		f.Int64("limit-upload", 0, "limit payload upload in bytes per second (0 is unlimited)")}
}

func (n nodeFlags) start(ctx context.Context, id ycn.Identity, t *ycn.TrackerClient, m ycn.Manifest) (*ycn.Node, error) {
	return ycn.StartNode(ctx, id, t, m, ycn.Store(*n.store), *n.listen, *n.host, *n.rate)
}

func runTask(ctx context.Context, command string, args []string) error {
	f := flags(command)
	t := declareTracker(f)
	if command == "tasks" || command == "status" {
		return runQuery(ctx, f, t, command, args)
	}
	n := declareNode(f)
	if command == "publish" {
		file := f.String("file", "", "regular file to publish")
		piece := f.Int("piece-size", 1<<20, "piece size in bytes")
		repo := f.String("kubo-repo", "", "optional private Kubo repository")
		if err := parse(f, args, t.identity, n.store, file); err != nil {
			return err
		}
		id, client, err := t.open()
		if err != nil {
			return err
		}
		m, err := ycn.Store(*n.store).Import(ctx, *file, *piece)
		if err != nil {
			return err
		}
		if *repo != "" {
			cid, err := (ycn.Kubo{Repo: *repo}).Add(ctx, ycn.Store(*n.store), m)
			if err != nil {
				return err
			}
			m.SetCID(cid)
		}
		if err := client.Publish(ctx, m); err != nil {
			return err
		}
		node, err := n.start(ctx, id, client, m)
		if err != nil {
			return err
		}
		if err := printJSON(map[string]any{"id": m.ID, "name": m.Name, "size": m.Size, "sha256": m.SHA256, "cid": m.CID, "peer": node.Address()}); err != nil {
			return err
		}
		return node.Seed()
	}
	task := f.String("id", "", "task ID")
	if command == "seed" {
		if err := parse(f, args, t.identity, n.store, task); err != nil {
			return err
		}
		id, client, err := t.open()
		if err != nil {
			return err
		}
		m, err := client.Manifest(ctx, *task)
		if err != nil {
			return err
		}
		node, err := n.start(ctx, id, client, m)
		if err != nil {
			return err
		}
		return node.Seed()
	}
	output := f.String("out", "", "output path (defaults to the published filename)")
	repo := f.String("kubo-repo", "", "optional private Kubo repository to import and pin the received file")
	mode := f.String("mode", "adaptive", "adaptive or fixed")
	source := f.String("source", "", "only download from this member")
	keep := f.Bool("keep-seeding", false, "continue seeding after output is committed")
	peers := f.Int("peers", 8, "maximum simultaneous source peers")
	pipeline := f.Int("pipeline", 256, "maximum in-flight 16 KiB block requests per peer")
	maxBatch := f.Int("max-batch", 16, "maximum pieces in one assignment")
	fixedBatch := f.Int("fixed-batch", 1, "pieces per assignment in fixed mode")
	timeout := f.Duration("timeout", 30*time.Minute, "deadline for fetching missing pieces")
	if err := parse(f, args, t.identity, n.store, task); err != nil {
		return err
	}
	if (*mode != "adaptive" && *mode != "fixed") || *timeout <= 0 {
		return errors.New("expected adaptive/fixed mode and a positive timeout")
	}
	id, client, err := t.open()
	if err != nil {
		return err
	}
	m, err := client.Manifest(ctx, *task)
	if err != nil {
		return err
	}
	if *output == "" {
		*output = m.Name
	}
	if err := ycn.EnsureOutput(*output); err != nil {
		return err
	}
	node, err := n.start(ctx, id, client, m)
	if err != nil {
		return err
	}
	started := time.Now()
	fetchCtx, cancel := context.WithTimeout(ctx, *timeout)
	stats, err := node.Download(fetchCtx, ycn.DownloadOptions{
		Adaptive: *mode == "adaptive", Source: *source, Peers: *peers, Pipeline: *pipeline,
		MaxBatch: *maxBatch, FixedBatch: *fixedBatch,
	})
	cancel()
	if err != nil {
		return err
	}
	if *repo != "" {
		if _, err := (ycn.Kubo{Repo: *repo}).Add(ctx, ycn.Store(*n.store), m); err != nil {
			return err
		}
	}
	if err := ycn.Store(*n.store).Assemble(ctx, m, *output); err != nil {
		return err
	}
	if err := printJSON(map[string]any{"id": m.ID, "sha256": m.SHA256, "path": *output,
		"elapsed_seconds": time.Since(started).Seconds(), "uploaded_bytes": node.Uploaded(), "transfer": stats}); err != nil {
		return err
	}
	if *keep {
		return node.Seed()
	}
	return nil
}

func runQuery(ctx context.Context, f *flag.FlagSet, t trackerFlags, command string, args []string) error {
	task := ""
	if command == "status" {
		f.StringVar(&task, "id", "", "task ID")
	}
	if err := parse(f, args, t.identity); err != nil {
		return err
	}
	_, client, err := t.open()
	if err != nil {
		return err
	}
	if command == "tasks" {
		tasks, err := client.Tasks(ctx)
		if err != nil {
			return err
		}
		return printJSON(tasks)
	}
	m, err := client.Manifest(ctx, task)
	if err != nil {
		return err
	}
	peers, err := client.Peers(ctx, task)
	if err != nil {
		return err
	}
	items := make([]map[string]any, 0, len(peers))
	for _, p := range peers {
		present, bytes := p.Progress(m)
		items = append(items, map[string]any{"name": p.Name, "address": p.Address, "verified_pieces": present,
			"verified_bytes": bytes, "uploaded_bytes": p.Uploaded, "downloaded_bytes": p.Downloaded, "last_seen": p.Updated})
	}
	return printJSON(map[string]any{"id": m.ID, "name": m.Name, "cid": m.CID, "size": m.Size, "pieces": len(m.Pieces), "peers": items})
}

func runKubo(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("expected a kubo subcommand")
	}
	f := flags("kubo " + args[0])
	repo := f.String("repo", "", "private Kubo repository")
	binary := f.String("ipfs", "ipfs", "path to the Kubo executable")
	k := ycn.Kubo{}
	configure := func() { k = ycn.Kubo{Repo: *repo, Binary: *binary} }
	switch args[0] {
	case "init":
		key := f.String("swarm-key", "", "path to swarm.key")
		host := f.String("listen", "127.0.0.1", "IPv4 swarm bind address")
		port := f.Int("swarm-port", 4001, "swarm TCP port")
		if err := parse(f, args[1:], repo, key); err != nil {
			return err
		}
		configure()
		return k.Init(ctx, *key, *host, *port)
	case "daemon":
		if err := parse(f, args[1:], repo); err != nil {
			return err
		}
		configure()
		return k.Daemon(ctx, os.Stderr)
	case "id":
		if err := parse(f, args[1:], repo); err != nil {
			return err
		}
		configure()
		data, err := k.ID(ctx)
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(data)
		return err
	case "connect":
		address := f.String("peer", "", "explicit private peer multiaddress")
		if err := parse(f, args[1:], repo, address); err != nil {
			return err
		}
		configure()
		return k.Connect(ctx, *address)
	case "restore":
		t := declareTracker(f)
		task := f.String("id", "", "task ID")
		output := f.String("out", "", "output path (defaults to the published filename)")
		if err := parse(f, args[1:], repo, t.identity, task); err != nil {
			return err
		}
		configure()
		_, client, err := t.open()
		if err != nil {
			return err
		}
		m, err := client.Manifest(ctx, *task)
		if err != nil {
			return err
		}
		if *output == "" {
			*output = filepath.Base(m.Name)
		}
		if err := ycn.EnsureOutput(*output); err != nil {
			return err
		}
		return k.Restore(ctx, m, *output)
	default:
		return fmt.Errorf("unknown kubo subcommand %q", args[0])
	}
}

func runDashboard(ctx context.Context, args []string) error {
	f := flags("dashboard")
	address := f.String("listen", "127.0.0.1:8765", "local HTTP listen address")
	demo := f.Bool("demo", false, "run the local four-node demo with temporary data")
	benchmark := f.String("benchmark", "", "optional summary.csv from the benchmark script")
	tracker := declareTracker(f)
	if err := parse(f, args); err != nil {
		return err
	}
	rows, err := console.LoadBenchmark(*benchmark)
	if err != nil {
		return fmt.Errorf("load dashboard benchmark: %w", err)
	}
	var app *console.Console
	if *demo {
		if *tracker.identity != "" {
			return errors.New("use -demo or an existing Tracker identity")
		}
		app = console.New(nil, console.LiveDemo(ctx), rows)
	} else {
		if *tracker.identity == "" {
			return errors.New("use -demo or provide -identity for an existing Tracker")
		}
		_, client, err := tracker.open()
		if err != nil {
			return err
		}
		app = console.New(client, nil, rows)
	}
	return app.Serve(ctx, *address, func(url string) {
		slog.Info("dashboard listening", "url", strings.SplitN(url, "#", 2)[0])
		printJSON(map[string]string{"url": url})
	})
}
