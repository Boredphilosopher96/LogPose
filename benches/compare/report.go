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
		"† marks a figure the client may have limited. Anything without a row here was not measured."}
	for _, key := range keys {
		rs := groups[key]
		slices.SortFunc(rs, func(a, b Report) int { return cmp.Compare(label(a), label(b)) })
		blocks = append(blocks, "## "+strings.ToUpper(key[:1])+key[1:], loadTable(rs))
		switch {
		case rs[0].Docs != nil:
			blocks = append(blocks, docTable(rs))
		case rs[0].Vectors != nil:
			blocks = append(blocks, vectorTable(rs), churnTable(rs))
		case rs[0].Ranked != nil:
			blocks = append(blocks, rankedTable(rs))
		}
	}
	_, err := fmt.Fprintln(w, strings.Join(blocks, "\n\n"))
	return err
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

func loadTable(rs []Report) string {
	rows := [][]string{}
	for _, r := range rs {
		l := r.Load
		disk := "not measured"
		if l.Footprint.DiskBytes > 0 {
			disk = fmt.Sprintf("%.2f", float64(l.Footprint.DiskBytes)/1e9)
		}
		rows = append(rows, []string{
			label(r) + " " + r.Version, count(l.RowsPerSecond) + dagger(l.ClientCores), fmt.Sprintf("%.0f", l.SettleSeconds),
			disk, fmt.Sprintf("%.2f", float64(l.Footprint.RSSBytes)/1e9),
		})
	}
	return table([]string{"System", "Rows/s loaded", "Then settling, s", "Disk, GB", "Memory, GB"}, rows)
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
// that load, and p50 with one client.
func cell(runs []Stats) string {
	best := slices.MaxFunc(runs, func(a, b Stats) int { return cmp.Compare(a.QPS, b.QPS) })
	text := fmt.Sprintf("%s/s%s @%d (%.1f+%.1f), %.1f, %.2f", count(best.QPS), dagger(best.ClientCores),
		best.Clients, best.ServerCores, best.ClientCores, best.P99, runs[0].P50)
	errors := 0
	for _, s := range runs {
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

func docTable(rs []Report) string {
	header := []string{"Operation"}
	for _, r := range rs {
		header = append(header, label(r))
	}
	rows := [][]string{}
	for i, op := range rs[0].Docs {
		row := []string{op.Operation}
		for _, r := range rs {
			if r.Docs[i].Unsupported {
				row = append(row, "no index for it")
			} else {
				row = append(row, cell(r.Docs[i].Runs))
			}
		}
		rows = append(rows, row)
	}
	return "Each cell: peak throughput @clients (server+client cores used, of 2+2), p99 in ms at that load, p50 in ms with one client.\n\n" + table(header, rows)
}

func vectorTable(rs []Report) string {
	header := []string{"Filter", "Recall"}
	for _, r := range rs {
		header = append(header, r.System)
	}
	rows := [][]string{}
	for i, vc := range rs[0].Vectors {
		for t, target := range recallTargets {
			row := []string{vc.Case, fmt.Sprintf("%.2f", target)}
			for _, r := range rs {
				p := r.Vectors[i].Points[t]
				if p.Met {
					row = append(row, cell(p.Runs))
				} else {
					row = append(row, fmt.Sprintf("%.3f at the highest setting tried", p.Recall))
				}
			}
			rows = append(rows, row)
		}
	}
	return "Each cell: peak throughput @clients (server+client cores used, of 2+2), p99 in ms at that load, p50 in ms with one client, at the cheapest setting that reaches the recall.\n\n" + table(header, rows)
}

func churnTable(rs []Report) string {
	rows := [][]string{}
	for _, r := range rs {
		rows = append(rows, []string{
			r.System, fmt.Sprintf("%.0f", r.Churn.AchievedRate), count(r.Churn.Search.QPS) + "/s",
			fmt.Sprintf("%.1f", r.Churn.Search.P99), fmt.Sprintf("%.3f", r.Churn.RecallDuringLoad),
			fmt.Sprintf("%.1f / %.1f", r.Freshness.P50, r.Freshness.Max),
		})
	}
	return "Unfiltered search by 4 clients while rows are rewritten, reading every acknowledged write.\n\n" +
		table([]string{"System", "Rows/s rewritten", "Search", "p99, ms", "Recall", "Write to searchable, ms (p50 / max)"}, rows)
}

func rankedTable(rs []Report) string {
	rows := [][]string{}
	for _, r := range rs {
		rows = append(rows, []string{r.System, fmt.Sprintf("%.3f", r.Ranked.Recall), cell(r.Ranked.Runs)})
	}
	return table([]string{"System", "Recall", "Peak throughput @clients (server+client cores), p99 ms, p50 ms with one client"}, rows)
}
