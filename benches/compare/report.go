package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// report prints Markdown tables, one section per workload and row count.
func report(w io.Writer, paths []string) error {
	groups := map[string][]Report{}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var r Report
		if err := json.Unmarshal(raw, &r); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		key := fmt.Sprintf("%s, %d rows, %d MiB server memory on %s", r.Workload, r.Rows, r.Limits.MemoryMB, r.Machine.CPU)
		groups[key] = append(groups[key], r)
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	blocks := []string{"# Results", "Each JSON file holds a full run, with its settings and notes. " +
		"With several runs, a throughput is the median one, the lower of two, with the lowest and highest in brackets. " +
		"† marks a figure the client may have limited. Anything without a row here was not measured."}
	for _, key := range keys {
		rs := bySystem(groups[key])
		blocks = append(blocks, "## "+strings.ToUpper(key[:1])+key[1:], loadTable(rs))
		switch {
		case rs[0][0].Docs != nil:
			blocks = append(blocks, docTable(rs))
		case rs[0][0].Vectors != nil:
			blocks = append(blocks, vectorTable(rs), churnTable(rs))
		case rs[0][0].Ranked != nil:
			blocks = append(blocks, rankedTable(rs))
		}
	}
	_, err := fmt.Fprintln(w, strings.Join(blocks, "\n\n"))
	return err
}

// bySystem collects the runs of each system, in order of its label.
func bySystem(rs []Report) [][]Report {
	slices.SortStableFunc(rs, func(a, b Report) int { return cmp.Compare(label(a), label(b)) })
	var systems [][]Report
	for i, r := range rs {
		if i == 0 || label(r) != label(rs[i-1]) {
			systems = append(systems, nil)
		}
		systems[len(systems)-1] = append(systems[len(systems)-1], r)
	}
	return systems
}

// median orders runs by a measure and returns the middle one, the lower of two, and the lowest and
// highest measure as text if there are several.
func median[R any](runs []R, of func(R) float64) (R, string) {
	runs = slices.Clone(runs)
	slices.SortFunc(runs, func(a, b R) int { return cmp.Compare(of(a), of(b)) })
	if len(runs) == 1 {
		return runs[0], ""
	}
	return runs[(len(runs)-1)/2], fmt.Sprintf(" [%s to %s]", count(of(runs[0])), count(of(runs[len(runs)-1])))
}

func label(r Report) string {
	if r.Durability == VendorDefault {
		return r.System + ", not synced"
	}
	return r.System
}

func table(header []string, rows [][]string) string {
	line := func(cells []string) string { return "| " + strings.Join(cells, " | ") + " |" }
	rule := make([]string, len(header))
	for i := range rule {
		rule[i] = "---"
	}
	lines := []string{line(header), line(rule)}
	for _, row := range rows {
		lines = append(lines, line(row))
	}
	return strings.Join(lines, "\n")
}

func loadTable(systems [][]Report) string {
	rows := [][]string{}
	for _, runs := range systems {
		r, spread := median(runs, func(r Report) float64 { return r.Load.RowsPerSecond })
		l := r.Load
		rows = append(rows, []string{
			label(r) + " " + r.Version, fmt.Sprint(len(runs)), count(l.RowsPerSecond) + dagger(l.ClientCores) + spread,
			fmt.Sprintf("%.0f", l.SettleSeconds), fmt.Sprintf("%.2f", float64(l.Footprint.DiskBytes)/1e9),
			fmt.Sprintf("%.2f", float64(l.Footprint.RSSBytes)/1e9),
		})
	}
	return table([]string{"System", "Runs", "Rows/s loaded", "Then settling, s", "Disk, GB", "Memory, GB"}, rows)
}

// dagger marks figures the client may have limited: it kept over 80% of its
// two CPUs busy.
func dagger(clientCores float64) string {
	if clientCores > 1.6 {
		return "†"
	}
	return ""
}

// cell shows peak throughput, the cores the server and client used then, p99 at
// that load, and p50 with one client. Each element holds one run's client counts.
func cell(runs [][]Stats) string {
	peak := func(run []Stats) Stats {
		return slices.MaxFunc(run, func(a, b Stats) int { return cmp.Compare(a.QPS, b.QPS) })
	}
	run, spread := median(runs, func(run []Stats) float64 { return peak(run).QPS })
	best := peak(run)
	text := fmt.Sprintf("%s/s%s%s @%d (%.1f+%.1f), %.1f, %.2f", count(best.QPS), dagger(best.ClientCores), spread,
		best.Clients, best.ServerCores, best.ClientCores, best.P99, run[0].P50)
	errors := 0
	for _, s := range slices.Concat(runs...) {
		errors += s.Errors
	}
	if errors > 0 {
		text += fmt.Sprintf(" (%d errors)", errors)
	}
	return text
}

func count(n float64) string {
	switch {
	case n >= 1e6:
		return fmt.Sprintf("%.2fM", n/1e6)
	case n >= 1e4:
		return fmt.Sprintf("%.1fk", n/1e3)
	default:
		return fmt.Sprintf("%.0f", n)
	}
}

const cells = "Each cell: peak throughput @clients (server+client cores used, of 2+2), p99 in ms at that load, p50 in ms with one client"

func docTable(systems [][]Report) string {
	header := []string{"Operation"}
	for _, runs := range systems {
		header = append(header, label(runs[0]))
	}
	rows := [][]string{}
	for i, op := range systems[0][0].Docs {
		row := []string{op.Operation}
		for _, runs := range systems {
			if runs[0].Docs[i].Unsupported {
				row = append(row, "no index for it")
				continue
			}
			var stats [][]Stats
			for _, r := range runs {
				stats = append(stats, r.Docs[i].Runs)
			}
			row = append(row, cell(stats))
		}
		rows = append(rows, row)
	}
	return cells + ".\n\n" + table(header, rows)
}

func vectorTable(systems [][]Report) string {
	header := []string{"Filter", "Recall"}
	for _, runs := range systems {
		header = append(header, label(runs[0]))
	}
	rows := [][]string{}
	for i, vc := range systems[0][0].Vectors {
		for t, target := range recallTargets {
			row := []string{vc.Case, fmt.Sprintf("%.2f", target)}
			for _, runs := range systems {
				var stats [][]Stats
				best := 0.0
				for _, r := range runs {
					p := r.Vectors[i].Points[t]
					best = max(best, p.Recall)
					if p.Met {
						stats = append(stats, p.Runs)
					}
				}
				if stats == nil {
					row = append(row, fmt.Sprintf("%.3f at the highest setting tried", best))
				} else {
					row = append(row, cell(stats))
				}
			}
			rows = append(rows, row)
		}
	}
	return cells + ", at the cheapest setting that reaches the recall.\n\n" + table(header, rows)
}

func churnTable(systems [][]Report) string {
	rows := [][]string{}
	for _, runs := range systems {
		r, spread := median(runs, func(r Report) float64 { return r.Churn.Search.QPS })
		rows = append(rows, []string{
			label(r), fmt.Sprintf("%.0f", r.Churn.AchievedRate), count(r.Churn.Search.QPS) + "/s" + spread,
			fmt.Sprintf("%.1f", r.Churn.Search.P99), fmt.Sprintf("%.3f", r.Churn.RecallDuringLoad),
			fmt.Sprintf("%.1f / %.1f", r.Freshness.P50, r.Freshness.Max),
		})
	}
	return "Unfiltered search by 4 clients while rows are rewritten, reading every acknowledged write.\n\n" +
		table([]string{"System", "Rows/s rewritten", "Search", "p99, ms", "Recall", "Write to searchable, ms (p50 / max)"}, rows)
}

func rankedTable(systems [][]Report) string {
	rows := [][]string{}
	for _, runs := range systems {
		var stats [][]Stats
		for _, r := range runs {
			stats = append(stats, r.Ranked.Runs)
		}
		rows = append(rows, []string{label(runs[0]), fmt.Sprintf("%.3f", runs[0].Ranked.Recall), cell(stats)})
	}
	return table([]string{"System", "Recall", "Peak throughput @clients (server+client cores), p99 ms, p50 ms with one client"}, rows)
}
