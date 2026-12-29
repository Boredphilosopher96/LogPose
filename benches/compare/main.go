// Command compare measures databases against each other on equal terms: the
// same rows, queries, CPU and memory limits, and durability promise.
//
//	compare run -system cassandra -workload docs
//	compare report results/*.json
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "%s "+format+"\n", append([]any{time.Now().Format("15:04:05")}, args...)...)
}

// Report is the result of one run of one workload on one system.
type Report struct {
	System     string           `json:"system"`
	Image      string           `json:"image"`
	Version    string           `json:"version"`
	Workload   string           `json:"workload"`
	Durability Durability       `json:"durability"`
	Rows       int              `json:"rows"`
	Started    time.Time        `json:"started"`
	Commit     string           `json:"harness_commit"`
	Machine    Machine          `json:"machine"`
	Limits     limits           `json:"limits"`
	Notes      []string         `json:"notes"`
	Check      *DurabilityCheck `json:"durability_check,omitempty"`
	Load       *LoadResult      `json:"load,omitempty"`
	Docs       []DocResult      `json:"docs,omitempty"`
	Vectors    []VectorResult   `json:"vectors,omitempty"`
	Ranked     *RankedResult    `json:"ranked,omitempty"`
	Churn      *ChurnResult     `json:"vector_churn,omitempty"`
	Freshness  *Stats           `json:"write_to_searchable,omitempty"`
}

// LoadResult is a durable bulk load followed by the system's own settling:
// flush, compaction and index builds.
type LoadResult struct {
	Rows          int       `json:"rows"`
	Clients       int       `json:"clients"`
	BatchRows     int       `json:"batch_rows"`
	IngestSeconds float64   `json:"ingest_seconds"`
	RowsPerSecond float64   `json:"rows_per_second"`
	SettleSeconds float64   `json:"settle_seconds"`
	IdleCores     float64   `json:"idle_cores"` // still busy when measuring began
	ServerCores   float64   `json:"server_cores"`
	ClientCores   float64   `json:"client_cores"`
	Footprint     Footprint `json:"footprint"`
}

// DocResult is one document operation across client counts.
type DocResult struct {
	Operation   string  `json:"operation"`
	Unsupported bool    `json:"unsupported,omitempty"`
	Runs        []Stats `json:"runs,omitempty"`
}

// SweepPoint is recall and serial latency at one effort setting.
type SweepPoint struct {
	Effort int     `json:"effort"`
	Recall float64 `json:"recall"`
	// Short counts queries that returned fewer rows than exist.
	Short int     `json:"short_answers"`
	P50   float64 `json:"p50_ms"`
	P99   float64 `json:"p99_ms"`
}

// OperatingPoint is throughput at the cheapest effort that meets a recall target.
type OperatingPoint struct {
	Target float64 `json:"recall_target"`
	Met    bool    `json:"met"`
	Effort int     `json:"effort"`
	Recall float64 `json:"recall"`
	Runs   []Stats `json:"runs,omitempty"`
}

// VectorResult is one filter case.
type VectorResult struct {
	Case   string           `json:"case"`
	Sweep  []SweepPoint     `json:"sweep"`
	Points []OperatingPoint `json:"operating_points"`
}

// ChurnResult is unfiltered search while rows are being rewritten.
type ChurnResult struct {
	Effort           int     `json:"effort"`
	TargetWriteRate  int     `json:"target_rows_per_second"`
	AchievedRate     float64 `json:"achieved_rows_per_second"`
	Search           Stats   `json:"search"`
	RecallDuringLoad float64 `json:"recall"`
}

type config struct {
	system, workload string
	durability       Durability
	rows, repeat     int
	workDir, output  string
	window           time.Duration
	docClients       []int
	vectorClients    []int
	limits           limits
}

func main() {
	if len(os.Args) < 2 {
		fail(errors.New("usage: compare run|report [flags]"))
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	switch os.Args[1] {
	case "run":
		fail(run(ctx, os.Args[2:]))
	case "report":
		fail(report(os.Stdout, os.Args[2:]))
	default:
		fail(fmt.Errorf("unknown command %q", os.Args[1]))
	}
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "compare:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (config, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return config{}, err
	}
	var c config
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	names := make([]string, 0, len(systems))
	for name := range systems {
		names = append(names, name)
	}
	slices.Sort(names)
	fs.StringVar(&c.system, "system", "", strings.Join(names, ", "))
	fs.StringVar(&c.workload, "workload", "docs", "docs, tiny, vectors, words or sparse")
	durability := fs.String("durability", string(Fsync), "fsync (synced before acknowledgement) or default (as shipped)")
	fs.IntVar(&c.rows, "rows", 0, "rows to load (default 200000000 tiny, 100000 vectors, 1000000 otherwise)")
	fs.IntVar(&c.repeat, "repeat", 1, "number of this run, for its report file")
	fs.StringVar(&c.workDir, "work", filepath.Join(home, ".cache", "logpose-yardstick"), "datasets and server data")
	fs.StringVar(&c.output, "out", "", "report file (default results/<workload>-<system>-<durability>-<rows>-<repeat>.json)")
	fs.DurationVar(&c.window, "window", 8*time.Second, "measured time per throughput run")
	docClients := fs.String("doc-clients", "1,16,64", "client counts for document operations")
	vectorClients := fs.String("vector-clients", "1,4,16", "client counts for vector search")
	fs.StringVar(&c.limits.ServerCPUs, "server-cpus", "0,1", "CPUs for the server")
	fs.StringVar(&c.limits.BuildCPUs, "build-cpus", "", "CPUs for the server while it loads vectors and builds indexes, if not the same")
	fs.StringVar(&c.limits.ClientCPUs, "client-cpus", "2,3", "CPUs for this program")
	fs.IntVar(&c.limits.MemoryMB, "memory", 0, "server memory limit in MiB (default 2048 for tiny, 10240 otherwise)")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if c.workDir, err = filepath.Abs(c.workDir); err != nil {
		return c, err
	}
	c.durability = Durability(*durability)
	if c.durability != Fsync && c.durability != VendorDefault {
		return c, fmt.Errorf("unknown durability %q", c.durability)
	}
	if _, ok := systems[c.system]; !ok {
		return c, fmt.Errorf("unknown system %q; have %s", c.system, strings.Join(names, ", "))
	}
	defaultRows := map[string]int{
		"docs": 1_000_000, "tiny": 200_000_000, "vectors": 100_000, "words": 1_000_000, "sparse": 1_000_000,
	}
	if defaultRows[c.workload] == 0 {
		return c, fmt.Errorf("unknown workload %q", c.workload)
	}
	if c.rows == 0 {
		c.rows = defaultRows[c.workload]
	}
	if c.limits.MemoryMB == 0 {
		c.limits.MemoryMB = 10240
		if c.workload == "tiny" {
			c.limits.MemoryMB = 2048 // less than the raw rows take
		}
	}
	if c.limits.BuildCPUs != "" && c.workload != "vectors" {
		return c, errors.New("-build-cpus is for vectors only")
	}
	// Whole tenants only, so that every range has all its rows.
	if (c.workload == "docs" || c.workload == "tiny") && c.rows%tenantRows != 0 {
		return c, fmt.Errorf("-rows must be a multiple of %d", tenantRows)
	}
	if c.docClients, err = parseInts(*docClients); err != nil {
		return c, err
	}
	if c.vectorClients, err = parseInts(*vectorClients); err != nil {
		return c, err
	}
	if c.output == "" {
		c.output = fmt.Sprintf("results/%s-%s-%s-%d-%d.json", c.workload, c.system, c.durability, c.rows, c.repeat)
	}
	return c, nil
}

func parseInts(list string) ([]int, error) {
	var ints []int
	for _, field := range strings.Split(list, ",") {
		n, err := strconv.Atoi(field)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("bad count %q", field)
		}
		ints = append(ints, n)
	}
	return ints, nil
}

// pinSelf keeps the client on its own CPUs. Threads inherit the mask, and a
// fresh exec applies it to threads the runtime has already started.
func pinSelf(cpus string) error {
	if os.Getenv("YARDSTICK_PINNED") != "" {
		return nil
	}
	taskset, err := exec.LookPath("taskset")
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	argv := append([]string{"taskset", "-c", cpus, self}, os.Args[1:]...)
	return syscall.Exec(taskset, argv, append(os.Environ(), "YARDSTICK_PINNED=1"))
}

func hostCPUs() int {
	raw, _ := os.ReadFile("/proc/cpuinfo")
	return strings.Count(string(raw), "processor\t:")
}

// buildCommit is the commit this binary was built from, marked if the tree
// had other changes.
func buildCommit() string {
	info, _ := debug.ReadBuildInfo()
	commit, dirty := "unknown", ""
	for _, s := range info.Settings {
		switch {
		case s.Key == "vcs.revision":
			commit = s.Value[:12]
		case s.Key == "vcs.modified" && s.Value == "true":
			dirty = "+dirty"
		}
	}
	return commit + dirty
}

func run(ctx context.Context, args []string) error {
	c, err := parseFlags(args)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(c.workDir, 0o755); err != nil {
		return err
	}
	// The first pass prepares the data on every CPU, then pinSelf starts over.
	var vectors *vectorSet
	var ranked *rankedSet
	switch dataDir := filepath.Join(c.workDir, "data"); c.workload {
	case "vectors":
		vectors, err = loadVectors(ctx, dataDir, c.rows)
	case "words", "sparse":
		ranked, err = loadRanked(ctx, dataDir, c.rows, c.workload == "words")
	}
	if err != nil {
		return err
	}
	if err := pinSelf(c.limits.ClientCPUs); err != nil {
		return err
	}
	machine, err := describeMachine(hostCPUs(), c.workDir)
	if err != nil {
		return err
	}
	sp := systems[c.system]
	r := &Report{
		System: c.system, Image: sp.image, Workload: c.workload, Durability: c.durability, Rows: c.rows,
		Started: time.Now().UTC(), Commit: buildCommit(),
		Machine: machine, Limits: c.limits, Notes: sp.notes,
	}
	logf("starting %s (%s)", c.system, sp.image)
	s, err := startServer(ctx, c.system, c.durability, c.limits, c.workDir)
	if err != nil {
		return err
	}
	defer s.stop()

	switch {
	case c.workload == "docs" && sp.docs != nil:
		store := sp.docs(s, c.durability)
		if err := open(ctx, store, r); err != nil {
			return err
		}
		defer store.Close()
		err = runDocs(ctx, c, s, store, r)
	case c.workload == "vectors" && sp.vectors != nil:
		store := sp.vectors(s, c.durability)
		if err := open(ctx, store, r); err != nil {
			return err
		}
		defer store.Close()
		err = runVectors(ctx, c, s, store, vectors, r)
	case c.workload == "tiny" && sp.tiny != nil:
		store := sp.tiny(s, c.durability)
		if err := open(ctx, store, r); err != nil {
			return err
		}
		defer store.Close()
		err = runTiny(ctx, c, s, store, r)
	case ranked != nil && sp.ranked != nil:
		store := sp.ranked(s, c.durability)
		if err := open(ctx, store, r); err != nil {
			return err
		}
		defer store.Close()
		err = runRanked(ctx, c, s, store, ranked, r)
	default:
		return fmt.Errorf("%s does not run workload %q", c.system, c.workload)
	}
	if err != nil {
		return err
	}
	logf("wrote %s", c.output)
	return writeJSON(c.output, r)
}

func open(ctx context.Context, a Adapter, r *Report) (err error) {
	if err := a.Open(ctx); err != nil {
		return err
	}
	r.Version, err = a.Version(ctx)
	return err
}

// load ingests rows from several clients and then lets the system settle.
func load(ctx context.Context, s *server, rows, batch int, put func(from, to int) error, settle func(context.Context) error) (*LoadResult, error) {
	const clients = 8
	serverBefore, clientBefore, start := s.cpuTime(), clientCPU(), time.Now()
	if err := parallel(rows, batch, clients, put); err != nil {
		return nil, fmt.Errorf("load: %w", err)
	}
	ingest := time.Since(start)
	serverCores := (s.cpuTime() - serverBefore).Seconds() / ingest.Seconds()
	clientCores := (clientCPU() - clientBefore).Seconds() / ingest.Seconds()
	logf("loaded %d rows in %.1fs (%.0f rows/s)", rows, ingest.Seconds(), float64(rows)/ingest.Seconds())
	start = time.Now()
	if err := settle(ctx); err != nil {
		return nil, fmt.Errorf("settle: %w", err)
	}
	settled, idle, err := s.awaitIdle(ctx, start)
	if err != nil {
		return nil, fmt.Errorf("settle: %w", err)
	}
	logf("settled in %.1fs", settled.Seconds())
	return &LoadResult{
		Rows: rows, Clients: clients, BatchRows: batch,
		IngestSeconds: ingest.Seconds(), RowsPerSecond: float64(rows) / ingest.Seconds(),
		SettleSeconds: settled.Seconds(), IdleCores: idle, ServerCores: serverCores, ClientCores: clientCores, Footprint: s.footprint(ctx),
	}, nil
}

const warmup = 2 * time.Second
