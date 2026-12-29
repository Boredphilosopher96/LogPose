package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Limits every server runs under, and the client's own CPUs. Keeping them
// apart stops the load generator from taking time from the server.
type limits struct {
	ServerCPUs string `json:"server_cpus"`
	ClientCPUs string `json:"client_cpus"`
	MemoryMB   int    `json:"server_memory_mb"`
	// BuildCPUs, if set, are the server's CPUs while it loads and indexes. It
	// restarts on ServerCPUs before anything is measured.
	BuildCPUs string `json:"build_cpus,omitempty"`
}

// HNSW build parameters, the same for every graph index.
const (
	hnswM     = 16
	hnswBuild = 200
)

// spec says how to start one system in Docker and how to talk to it.
type spec struct {
	image   string
	dataDir string // where the container keeps its data
	// args returns extra docker flags, then the image's command.
	args    func(d Durability, memoryMB int, scratch string) (flags, command []string, err error)
	docs    func(s *server, d Durability) DocStore    // nil if not supported
	vectors func(s *server, d Durability) VectorStore // nil if not supported
	tiny    func(s *server, d Durability) TinyStore   // nil if not supported
	ranked  func(s *server, d Durability) RankedStore // nil if not supported
	// log matches traced syncs of the write-ahead log.
	log *regexp.Regexp
	// notes explain settings a reader needs to judge the numbers.
	notes []string
}

var systems = map[string]spec{
	"cassandra": {
		image: "cassandra:5.0.9", dataDir: "/var/lib/cassandra", args: cassandraArgs,
		log:     regexp.MustCompile(`commitlog|msync\(`), /* the log is memory-mapped */
		docs:    func(s *server, _ Durability) DocStore { return &cassandra{server: s} },
		tiny:    func(s *server, _ Durability) TinyStore { return &cassandra{server: s} },
		vectors: func(s *server, _ Durability) VectorStore { return &cassandraVectors{cassandra{server: s}} },
		notes: []string{
			"Uses Cassandra 5's faster options: trie memtables, BTI sstables, SAI indexes, and a file cache of 20% of the memory limit. The heap is half of it, up to 4 GiB.",
			"The official image runs Java 17, where Cassandra's vector library falls back to scalar distance code. It needs Java 20 or later for SIMD.",
			"fsync is commitlog_sync: batch. default is commitlog_sync: periodic, which can lose up to 10 s of acknowledged writes on power loss.",
			"Vector recall is tuned through LIMIT, because Cassandra 5.0 has no beam width setting.",
		},
	},
	"scylladb": {
		image: "scylladb/scylla:2025.4.10", dataDir: "/var/lib/scylla", args: scyllaArgs,
		log:  regexp.MustCompile("commitlog"),
		docs: func(s *server, _ Durability) DocStore { return &cassandra{server: s, scylla: true} },
		tiny: func(s *server, _ Durability) TinyStore { return &cassandra{server: s, scylla: true} },
		notes: []string{
			"Runs in developer mode because the disk is ext4. ScyllaDB recommends XFS, so its writes may be faster in production.",
			"Busy-polls its two dedicated CPUs, so its core count says nothing about load. It reserves 80% of the memory limit at start.",
			"Uses the Apache driver, which is not shard-aware. ScyllaDB's own driver would save it some cross-core hops.",
			"Has equality indexes only, and no vector search in the self-hosted image.",
		},
	},
	"mongodb": {
		image: "mongo:8.0.40", dataDir: "/data/db", args: mongoArgs,
		log:  regexp.MustCompile("journal"),
		docs: func(_ *server, d Durability) DocStore { return &mongoDB{durability: d} },
		notes: []string{
			"fsync is write concern j: true.",
			"Community edition has no vector index.",
		},
	},
	"logpose": {
		image: "debian:trixie-slim", dataDir: "/data", args: logPoseArgs,
		log:     regexp.MustCompile(`/data/`),
		docs:    func(*server, Durability) DocStore { return &logPose{} },
		tiny:    func(*server, Durability) TinyStore { return &logPose{} },
		vectors: func(*server, Durability) VectorStore { return &logPose{} },
		ranked:  func(*server, Durability) RankedStore { return &logPose{} },
		notes: []string{
			"Speaks JSON over HTTP, which costs both sides more than the binary protocols of the others.",
			"Its memory budget is 40% of the limit, and the page cache can use the rest.",
		},
	},
	"milvus": {
		image: "milvusdb/milvus:v2.6.24", dataDir: "/var/lib/milvus", args: milvusArgs,
		log:     regexp.MustCompile("/wp/|rdb_data"),
		docs:    func(*server, Durability) DocStore { return &milvus{} },
		vectors: func(*server, Durability) VectorStore { return &milvus{indexType: "HNSW"} },
		ranked:  func(*server, Durability) RankedStore { return &milvus{} },
		notes: []string{
			"Standalone, embedded etcd, local storage. Reads use Bounded consistency, its default, and Strong where the workload needs read-your-writes.",
			"fsync uses the Woodpecker log on local disk. default leaves mq.type at default, and that log is not synced before writes are acknowledged.",
			"Its disk figure includes segments that compaction replaced, which Milvus keeps for three hours.",
		},
	},
}

func init() {
	mapped := systems["cassandra"]
	mapped.args = func(d Durability, memoryMB int, scratch string) ([]string, []string, error) {
		flags, command, err := cassandraArgs(d, memoryMB, scratch)
		command[1] = "echo 'disk_access_mode: mmap' >> /etc/cassandra/cassandra.yaml\n" + command[1]
		return flags, command, err
	}
	mapped.docs = func(s *server, _ Durability) DocStore { return &cassandra{server: s, mapped: true} }
	mapped.tiny, mapped.vectors = nil, nil
	mapped.notes = append([]string{"Reads uncompressed files through memory maps. That is faster than Cassandra's defaults while the data fits in memory, and slower once it doesn't."}, mapped.notes...)
	systems["cassandra-mmap"] = mapped
	for name, indexType := range map[string]string{"milvus-sq8": "HNSW_SQ", "milvus-rabitq": "IVF_RABITQ"} {
		s := systems["milvus"]
		s.docs, s.ranked = nil, nil
		s.vectors = func(*server, Durability) VectorStore { return &milvus{indexType: indexType} }
		systems[name] = s
	}
}

func cassandraArgs(d Durability, memoryMB int, _ string) ([]string, []string, error) {
	edits := `set -e
cd /etc/cassandra
sed -i -e '/^storage_compatibility_mode:/d' -e '/^compaction_throughput:/d' -e 's/inherits: skiplist/inherits: trie/' cassandra.yaml
printf 'storage_compatibility_mode: NONE\ncompaction_throughput: 0MiB/s\nsstable:\n  selected_format: bti\n' >> cassandra.yaml
` + fmt.Sprintf("echo 'file_cache_size: %dMiB' >> cassandra.yaml\n", memoryMB/5)
	if d == Fsync {
		edits += "sed -i -e '/^commitlog_sync_period:/d' -e 's/^commitlog_sync:.*/commitlog_sync: batch/' cassandra.yaml\n"
	}
	// Loading 8M rows ran it out of heap with 1.6 and with 2 GiB.
	heap := min(memoryMB/2, 4096)
	return []string{
		"-e", fmt.Sprintf("MAX_HEAP_SIZE=%dM", heap), "-e", fmt.Sprintf("HEAP_NEWSIZE=%dM", memoryMB/10),
		"-e", "JVM_EXTRA_OPTS=-Dcassandra.sai.vector.allow_custom_parameters=true",
		"-e", "CASSANDRA_LISTEN_ADDRESS=127.0.0.1", "-e", "CASSANDRA_BROADCAST_ADDRESS=127.0.0.1",
		"-e", "CASSANDRA_RPC_ADDRESS=127.0.0.1",
		"--entrypoint", "bash",
	}, []string{"-c", edits + "exec docker-entrypoint.sh cassandra -f"}, nil
}

func scyllaArgs(d Durability, memoryMB int, _ string) ([]string, []string, error) {
	edits := "set -e\n"
	if d == Fsync {
		edits += `sed -i -e '/^commitlog_sync_period_in_ms:/d' -e 's/^commitlog_sync:.*/commitlog_sync: batch\ncommitlog_sync_batch_window_in_ms: 1/' /etc/scylla/scylla.yaml
`
	}
	return []string{"--user", "root", "--entrypoint", "bash"}, []string{"-c", edits +
		fmt.Sprintf("exec /docker-entrypoint.py --smp 2 --memory %dM ", memoryMB*8/10) +
		"--overprovisioned 0 --io-setup 0 --disable-version-check " +
		"--listen-address 127.0.0.1 --rpc-address 127.0.0.1 --broadcast-address 127.0.0.1 --broadcast-rpc-address 127.0.0.1 --seeds 127.0.0.1"}, nil
}

func mongoArgs(Durability, int, string) ([]string, []string, error) {
	return nil, []string{"mongod", "--bind_ip", "127.0.0.1"}, nil
}

func milvusArgs(d Durability, _ int, scratch string) ([]string, []string, error) {
	user := "# no overrides\n"
	if d == Fsync {
		user = "mq:\n  type: woodpecker\nwoodpecker:\n  storage:\n    type: local\n"
	}
	etcd := "listen-client-urls: http://127.0.0.1:2379\nadvertise-client-urls: http://127.0.0.1:2379\n" +
		"quota-backend-bytes: 4294967296\nauto-compaction-mode: revision\nauto-compaction-retention: '1000'\n"
	flags := []string{
		"--security-opt", "seccomp:unconfined",
		"-e", "ETCD_USE_EMBED=true", "-e", "ETCD_DATA_DIR=/var/lib/milvus/etcd",
		"-e", "ETCD_CONFIG_PATH=/milvus/configs/embedEtcd.yaml",
		"-e", "COMMON_STORAGETYPE=local", "-e", "DEPLOY_MODE=STANDALONE",
	}
	for name, content := range map[string]string{"user.yaml": user, "embedEtcd.yaml": etcd} {
		path := filepath.Join(scratch, name)
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			return nil, nil, err
		}
		flags = append(flags, "-v", path+":/milvus/configs/"+name)
	}
	return flags, []string{"milvus", "run", "standalone"}, nil
}

// server is one running container.
type server struct {
	container string
	dir       string
	cgroup    string
	polls     bool // keeps its CPUs busy even when idle
}

func docker(ctx context.Context, args ...string) (string, error) {
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(string(out)), nil
}

// startServer runs a system on an empty data directory. Host networking keeps
// Docker's userland proxy out of the request path.
func startServer(ctx context.Context, name string, d Durability, lim limits, workDir string) (*server, error) {
	sp := systems[name]
	s := &server{container: "yardstick-" + name, dir: filepath.Join(workDir, "run", name), polls: name == "scylladb"}
	s.stop()
	data, scratch := filepath.Join(s.dir, "data"), filepath.Join(s.dir, "config")
	for _, dir := range []string{data, scratch} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	flags, command, err := sp.args(d, lim.MemoryMB, scratch)
	if err != nil {
		return nil, err
	}
	memory := fmt.Sprintf("%dm", lim.MemoryMB)
	cpus := cmp.Or(lim.BuildCPUs, lim.ServerCPUs)
	args := []string{"run", "-d", "--name", s.container, "--network", "host",
		"--cpuset-cpus", cpus, "--memory", memory, "--memory-swap", memory,
		"-v", data + ":" + sp.dataDir}
	args = append(append(append(args, flags...), sp.image), command...)
	id, err := docker(ctx, args...)
	if err != nil {
		return nil, err
	}
	if s.cgroup, err = findCgroup(id); err != nil {
		s.stop()
		return nil, err
	}
	return s, nil
}

func (s *server) stop() {
	_, _ = docker(context.Background(), "rm", "-f", s.container)
	_ = os.RemoveAll(s.dir)
}

// moveTo restarts the server on other CPUs, so that its thread pools fit them.
func (s *server) moveTo(ctx context.Context, cpus string) error {
	if _, err := docker(ctx, "update", "--cpuset-cpus", cpus, s.container); err != nil {
		return err
	}
	_, err := docker(ctx, "restart", "--timeout", "60", s.container)
	return err
}

func (s *server) exec(ctx context.Context, command ...string) (string, error) {
	return docker(ctx, append([]string{"exec", s.container}, command...)...)
}

// findCgroup locates the container's CPU accounting directory under cgroup v1
// or v2.
func findCgroup(id string) (string, error) {
	for _, pattern := range []string{
		"/sys/fs/cgroup/cpuacct/docker/" + id, "/sys/fs/cgroup/cpu,cpuacct/docker/" + id,
		"/sys/fs/cgroup/docker/" + id, "/sys/fs/cgroup/system.slice/docker-" + id + ".scope",
	} {
		if _, err := os.Stat(pattern); err == nil {
			return pattern, nil
		}
	}
	return "", errors.New("cannot find the container's cgroup")
}

// cpuTime is the CPU time the container has used so far.
func (s *server) cpuTime() time.Duration {
	if raw, err := os.ReadFile(filepath.Join(s.cgroup, "cpuacct.usage")); err == nil {
		ns, _ := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		return time.Duration(ns)
	}
	raw, _ := os.ReadFile(filepath.Join(s.cgroup, "cpu.stat"))
	var usec int64
	_, _ = fmt.Sscanf(string(raw), "usage_usec %d", &usec)
	return time.Duration(usec) * time.Microsecond
}

// awaitIdle waits until background work has stopped, whatever the system says
// about it, and returns how long that took since start and the cores still busy.
func (s *server) awaitIdle(ctx context.Context, start time.Time) (settled time.Duration, idle float64, err error) {
	const window, limit = 5 * time.Second, 30 * time.Minute
	began := time.Now()
	for {
		settled = time.Since(start)
		before := s.cpuTime()
		select {
		case <-ctx.Done():
			return settled, idle, ctx.Err()
		case <-time.After(window):
		}
		idle = (s.cpuTime() - before).Seconds() / window.Seconds()
		if idle < 0.3 || s.polls {
			return settled, idle, nil
		}
		if time.Since(began) > limit {
			return settled, idle, fmt.Errorf("the server still keeps %.1f cores busy after %v", idle, limit)
		}
	}
}

func (s *server) pids() []string {
	raw, _ := os.ReadFile(filepath.Join(s.cgroup, "cgroup.procs"))
	return strings.Fields(string(raw))
}

// Footprint is what the server holds after a phase.
type Footprint struct {
	RSSBytes  int64 `json:"anonymous_rss_bytes"` // leaves out mapped and cached files
	DiskBytes int64 `json:"disk_bytes"`
}

func (s *server) footprint(ctx context.Context) Footprint {
	var f Footprint
	for _, pid := range s.pids() {
		raw, _ := os.ReadFile("/proc/" + pid + "/status")
		if m := regexp.MustCompile(`RssAnon:\s+(\d+) kB`).FindSubmatch(raw); m != nil {
			kb, _ := strconv.ParseInt(string(m[1]), 10, 64)
			f.RSSBytes += kb << 10
		}
	}
	// du still prints the total, but fails, when a file is deleted while it runs.
	out, _ := exec.CommandContext(ctx, "du", "-sB1", filepath.Join(s.dir, "data")).Output()
	_, _ = fmt.Sscan(string(out), &f.DiskBytes)
	return f
}

// DurabilityCheck is evidence for what an acknowledgement means: what the
// server synced while a client sent writes one at a time.
type DurabilityCheck struct {
	Writes int `json:"writes"`
	// LogSyncs counts sync system calls on the write-ahead log.
	LogSyncs int `json:"log_syncs"`
	// RingSyncs counts syncs sent through io_uring, which strace cannot see.
	// The kernel does not say which file they are for.
	RingSyncs int `json:"ring_syncs"`
	// SyncOpenLogs counts log files held open with O_SYNC or O_DSYNC, where
	// every write is a sync and no system call shows it.
	SyncOpenLogs int `json:"sync_open_logs"`
	// Evidence says what those counts show.
	Evidence string `json:"evidence"`
}

// checkDurability traces the server while write runs n times in sequence. It
// cannot see a sync that finishes after the acknowledgement it belongs to, so
// it catches a system that skips syncs, not one that acknowledges early.
func (s *server) checkDurability(log *regexp.Regexp, n int, write func(i int) error) (DurabilityCheck, error) {
	check := DurabilityCheck{Writes: n}
	trace := filepath.Join(s.dir, "strace.txt")
	args := []string{"-f", "-y", "-qq", "-o", trace, "-e", "trace=fsync,fdatasync,sync_file_range,msync"}
	for _, pid := range s.pids() {
		args = append(args, "-p", pid)
	}
	tracer := exec.Command("strace", args...)
	if err := tracer.Start(); err != nil {
		return check, fmt.Errorf("strace: %w", err)
	}
	if err := traceRing("1"); err != nil {
		return check, err
	}
	time.Sleep(3 * time.Second) // attaching to every thread takes a moment
	var err error
	for i := 0; i < n && err == nil; i++ {
		err = write(i)
	}
	_ = tracer.Process.Signal(os.Interrupt)
	_ = tracer.Wait()
	if err != nil {
		return check, err
	}
	if err := traceRing("0"); err != nil {
		return check, err
	}
	ring, err := os.ReadFile(tracefs + "/trace")
	if err != nil {
		return check, err
	}
	check.RingSyncs = strings.Count(string(ring), "io_uring_submit_req:")
	raw, err := os.ReadFile(trace)
	if err != nil {
		return check, err
	}
	for _, line := range strings.Split(string(raw), "\n") {
		// An interrupted call prints twice; only its first line has the file.
		if strings.Contains(line, "sync") && log.MatchString(line) {
			check.LogSyncs++
		}
	}
	const syncFlags = 0o4010000 // O_SYNC | O_DSYNC
	flagsPattern := regexp.MustCompile(`flags:\s+(\d+)`)
	for _, pid := range s.pids() {
		files, _ := filepath.Glob("/proc/" + pid + "/fd/*")
		for _, file := range files {
			target, _ := os.Readlink(file)
			if !log.MatchString(target) {
				continue
			}
			info, _ := os.ReadFile("/proc/" + pid + "/fdinfo/" + filepath.Base(file))
			if m := flagsPattern.FindSubmatch(info); m != nil {
				if flags, _ := strconv.ParseInt(string(m[1]), 8, 64); flags&syncFlags != 0 {
					check.SyncOpenLogs++
				}
			}
		}
	}
	switch {
	case check.LogSyncs >= n:
		check.Evidence = "the log was synced at least once per write"
	case check.RingSyncs >= n:
		check.Evidence = "the server synced at least once per write, through io_uring"
	case check.SyncOpenLogs > 0:
		check.Evidence = "the log is open with O_DSYNC, so its writes are durable; whether they precede the acknowledgement rests on the configuration"
	default:
		check.Evidence = "writes were acknowledged without a log sync each"
	}
	return check, nil
}

const tracefs = "/sys/kernel/tracing"

// traceRing turns kernel tracing of io_uring sync requests on ("1") or off.
func traceRing(state string) error {
	const event = tracefs + "/events/io_uring/io_uring_submit_req"
	if _, err := os.Stat(event); err != nil {
		if err := unix.Mount("nodev", tracefs, "tracefs", 0, ""); err != nil {
			return fmt.Errorf("mount tracefs: %w", err)
		}
	}
	if state == "1" {
		const fsync = 3 // IORING_OP_FSYNC, which also carries fdatasync
		if err := os.WriteFile(event+"/filter", fmt.Appendf(nil, "opcode == %d", fsync), 0); err != nil {
			return err
		}
		if err := os.WriteFile(tracefs+"/trace", nil, 0); err != nil {
			return err
		}
	}
	return os.WriteFile(event+"/enable", []byte(state), 0)
}

// Machine describes the host, so results from different hosts are not mixed.
type Machine struct {
	CPU           string  `json:"cpu"`
	CPUs          int     `json:"cpus"`
	MemoryBytes   int64   `json:"memory_bytes"`
	Kernel        string  `json:"kernel"`
	Filesystem    string  `json:"filesystem"`
	MountOptions  string  `json:"mount_options"` // nobarrier here means syncs do not reach the medium
	FdatasyncP50  float64 `json:"fdatasync_4k_p50_ms"`
	FdatasyncP99  float64 `json:"fdatasync_4k_p99_ms"`
	LoadAvgBefore string  `json:"load_average_before"`
}

func describeMachine(cpus int, workDir string) (Machine, error) {
	m := Machine{CPUs: cpus}
	grab := func(path, pattern string) string {
		raw, _ := os.ReadFile(path)
		if g := regexp.MustCompile(pattern).FindSubmatch(raw); g != nil {
			return string(g[1])
		}
		return ""
	}
	m.CPU = grab("/proc/cpuinfo", `model name\s+: (.*)`)
	kb, _ := strconv.ParseInt(grab("/proc/meminfo", `MemTotal:\s+(\d+)`), 10, 64)
	m.MemoryBytes = kb << 10
	m.Kernel = grab("/proc/sys/kernel/osrelease", `(.*)`)
	m.LoadAvgBefore = grab("/proc/loadavg", `(\S+ \S+ \S+)`)
	if out, err := exec.Command("stat", "-f", "-c", "%T", workDir).Output(); err == nil {
		m.Filesystem = strings.TrimSpace(string(out))
	}
	if out, err := exec.Command("findmnt", "-no", "OPTIONS", "-T", workDir).Output(); err == nil {
		m.MountOptions = strings.TrimSpace(string(out))
	}
	f, err := os.CreateTemp(workDir, "sync")
	if err != nil {
		return m, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	var took []time.Duration
	block := make([]byte, 4096)
	for range 1000 {
		start := time.Now()
		if _, err := f.Write(block); err != nil {
			return m, err
		}
		if err := unix.Fdatasync(int(f.Fd())); err != nil {
			return m, err
		}
		took = append(took, time.Since(start))
	}
	s := summarize(took)
	m.FdatasyncP50, m.FdatasyncP99 = s.P50, s.P99
	return m, nil
}

func writeJSON(path string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}
