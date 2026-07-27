package dashboard

import (
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"sort"

	streamlet "github.com/itoolkits/streamlet"
)

type Snapshotter interface {
	Snapshot() streamlet.RuntimeSnapshot
}

type Handler struct {
	snapshotter Snapshotter
	tpl         *template.Template
}

type nodeView struct {
	Name        string
	Kind        string
	State       string
	StateClass  string
	LastError   string
	In          uint64
	Out         uint64
	Errors      uint64
	QueueDepth  int
	Parallelism int
	QueueSize   int
	Labels      []labelView
	X           int
	Y           int
	W           int
	H           int
}

type labelView struct {
	Key   string
	Value string
}

type edgeView struct {
	X1   int
	Y1   int
	X2   int
	Y2   int
	Mode string
}

type pageData struct {
	Title       string
	Snapshot    streamlet.RuntimeSnapshot
	Nodes       []nodeView
	Edges       []edgeView
	Summaries   []summaryItem
	Running     int
	Failed      int
	TotalDepth  int
	NodeCount   int
	EdgeCount   int
	SourceCount int
	ProcCount   int
	SinkCount   int
}

type summaryItem struct {
	Label string
	Value string
}

func New(snapshotter Snapshotter) *Handler {
	funcs := template.FuncMap{
		"graphWidth":  graphWidth,
		"graphHeight": graphHeight,
		"add":         add,
		"sub":         sub,
	}
	return &Handler{snapshotter: snapshotter, tpl: template.Must(template.New("dashboard").Funcs(funcs).Parse(pageTemplate))}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.snapshotter == nil {
		http.Error(w, "dashboard not configured", http.StatusServiceUnavailable)
		return
	}
	snapshot := h.snapshotter.Snapshot()
	switch r.URL.Path {
	case "/api/runtime":
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = jsonNewEncoder(w).Encode(snapshot)
		return
	case "/":
		fallthrough
	default:
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		data := buildPageData(snapshot)
		if err := h.tpl.Execute(w, data); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}
}

func buildPageData(snapshot streamlet.RuntimeSnapshot) pageData {
	kindCount := map[streamlet.NodeKind]int{}
	running := 0
	failed := 0
	totalDepth := 0
	for _, node := range snapshot.Job.Nodes {
		kindCount[node.Kind]++
		totalDepth += node.QueueDepth
		if node.State == streamlet.StateRunning {
			running++
		}
		if node.State == streamlet.StateFailed {
			failed++
		}
	}

	nodes, edges := layout(snapshot)
	data := pageData{
		Title:       snapshot.Job.Name,
		Snapshot:    snapshot,
		Nodes:       nodes,
		Edges:       edges,
		Running:     running,
		Failed:      failed,
		TotalDepth:  totalDepth,
		NodeCount:   len(snapshot.Job.Nodes),
		EdgeCount:   len(snapshot.Job.Edges),
		SourceCount: kindCount[streamlet.NodeSource],
		ProcCount:   kindCount[streamlet.NodeProcessor],
		SinkCount:   kindCount[streamlet.NodeSink],
		Summaries: []summaryItem{
			{Label: "Nodes", Value: fmt.Sprintf("%d", len(snapshot.Job.Nodes))},
			{Label: "Edges", Value: fmt.Sprintf("%d", len(snapshot.Job.Edges))},
			{Label: "Sources", Value: fmt.Sprintf("%d", kindCount[streamlet.NodeSource])},
			{Label: "Processors", Value: fmt.Sprintf("%d", kindCount[streamlet.NodeProcessor])},
			{Label: "Sinks", Value: fmt.Sprintf("%d", kindCount[streamlet.NodeSink])},
			{Label: "Running", Value: fmt.Sprintf("%d", running)},
			{Label: "Failed", Value: fmt.Sprintf("%d", failed)},
			{Label: "Queue depth", Value: fmt.Sprintf("%d", totalDepth)},
		},
	}
	return data
}

func layout(snapshot streamlet.RuntimeSnapshot) ([]nodeView, []edgeView) {
	if len(snapshot.Job.Nodes) == 0 {
		return nil, nil
	}
	incoming := make(map[string]int)
	children := make(map[string][]string)
	for _, edge := range snapshot.Job.Edges {
		incoming[edge.To]++
		children[edge.From] = append(children[edge.From], edge.To)
	}
	layer := make(map[string]int)
	queue := make([]string, 0, len(snapshot.Job.Nodes))
	for _, node := range snapshot.Job.Nodes {
		if incoming[node.Name] == 0 {
			queue = append(queue, node.Name)
		}
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		for _, child := range children[name] {
			if next := layer[name] + 1; next > layer[child] {
				layer[child] = next
			}
			incoming[child]--
			if incoming[child] == 0 {
				queue = append(queue, child)
			}
		}
	}
	groups := map[int][]streamlet.NodeSnapshot{}
	maxLayer := 0
	for _, node := range snapshot.Job.Nodes {
		lvl := layer[node.Name]
		if lvl > maxLayer {
			maxLayer = lvl
		}
		groups[lvl] = append(groups[lvl], node)
	}

	const (
		boxW      = 240
		boxH      = 106
		gapX      = 48
		gapY      = 28
		topMargin = 36
		leftPad   = 36
	)

	width := leftPad*2 + (maxLayer+1)*boxW + maxLayer*gapX
	rows := 0
	for _, nodes := range groups {
		if len(nodes) > rows {
			rows = len(nodes)
		}
	}
	height := topMargin*2 + rows*boxH + max(0, rows-1)*gapY
	_ = width
	_ = height

	positions := make(map[string]nodeView, len(snapshot.Job.Nodes))
	for lvl := 0; lvl <= maxLayer; lvl++ {
		nodes := groups[lvl]
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].Name < nodes[j].Name })
		for i, node := range nodes {
			x := leftPad + lvl*(boxW+gapX)
			y := topMargin + i*(boxH+gapY)
			positions[node.Name] = nodeView{
				Name:        node.Name,
				Kind:        string(node.Kind),
				State:       node.State,
				StateClass:  stateClass(node.State),
				LastError:   node.LastError,
				In:          node.In,
				Out:         node.Out,
				Errors:      node.Errors,
				QueueDepth:  node.QueueDepth,
				Parallelism: node.Parallelism,
				QueueSize:   node.QueueSize,
				Labels:      labelPairs(node.Labels),
				X:           x,
				Y:           y,
				W:           boxW,
				H:           boxH,
			}
		}
	}

	nodes := make([]nodeView, 0, len(snapshot.Job.Nodes))
	for _, node := range snapshot.Job.Nodes {
		nodes = append(nodes, positions[node.Name])
	}

	edges := make([]edgeView, 0, len(snapshot.Job.Edges))
	for _, edge := range snapshot.Job.Edges {
		from := positions[edge.From]
		to := positions[edge.To]
		edges = append(edges, edgeView{
			X1:   from.X + from.W,
			Y1:   from.Y + from.H/2,
			X2:   to.X,
			Y2:   to.Y + to.H/2,
			Mode: string(edge.Mode),
		})
	}

	return nodes, edges
}

func stateClass(state string) string {
	switch state {
	case streamlet.StateRunning:
		return "running"
	case streamlet.StateFailed:
		return "failed"
	case streamlet.StateStopped:
		return "stopped"
	default:
		return "pending"
	}
}

func labelPairs(labels map[string]string) []labelView {
	if len(labels) == 0 {
		return nil
	}
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	pairs := make([]labelView, 0, len(keys))
	for _, key := range keys {
		pairs = append(pairs, labelView{Key: key, Value: labels[key]})
	}
	return pairs
}

func jsonNewEncoder(w http.ResponseWriter) interface{ Encode(any) error } {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc
}

const pageTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta http-equiv="refresh" content="2">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{if .Title}}{{.Title}}{{else}}streamlet{{end}}</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #071019;
      --panel: #0d1723;
      --panel-2: #101c2a;
      --line: #223247;
      --text: #e4edf7;
      --muted: #8ca1b9;
      --accent: #74d6ff;
      --good: #34d399;
      --warn: #fbbf24;
      --bad: #fb7185;
      --idle: #64748b;
      --shadow: 0 16px 44px rgba(0, 0, 0, 0.34);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: radial-gradient(circle at top, rgba(116,214,255,0.08), transparent 28%), var(--bg);
      color: var(--text);
      font: 14px/1.45 "SFMono-Regular", "SF Mono", Consolas, "Liberation Mono", monospace;
    }
    .wrap { max-width: 1480px; margin: 0 auto; padding: 28px; }
    .top {
      display: flex; justify-content: space-between; gap: 20px; align-items: flex-start;
      margin-bottom: 20px;
    }
    h1 { margin: 0 0 10px; font-size: 26px; letter-spacing: 0; }
    .meta { color: var(--muted); display: flex; gap: 14px; flex-wrap: wrap; }
    .badge {
      display: inline-flex; align-items: center; gap: 8px; padding: 6px 10px; border: 1px solid var(--line);
      border-radius: 999px; background: rgba(255,255,255,0.02);
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--idle); box-shadow: 0 0 0 4px rgba(100,116,139,0.16); }
    .dot.running { background: var(--good); box-shadow: 0 0 0 4px rgba(52,211,153,0.14); }
    .dot.failed { background: var(--bad); box-shadow: 0 0 0 4px rgba(251,113,133,0.14); }
    .dot.stopped { background: var(--warn); box-shadow: 0 0 0 4px rgba(251,191,36,0.14); }
    .grid {
      display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; margin-bottom: 18px;
    }
    .card {
      background: linear-gradient(180deg, rgba(255,255,255,0.03), rgba(255,255,255,0.01));
      border: 1px solid var(--line); border-radius: 12px; padding: 14px 16px; box-shadow: var(--shadow);
    }
    .card .label { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: .04em; }
    .card .value { margin-top: 8px; font-size: 22px; }
    .panel {
      background: linear-gradient(180deg, rgba(255,255,255,0.03), rgba(255,255,255,0.01));
      border: 1px solid var(--line); border-radius: 16px; box-shadow: var(--shadow); overflow: hidden;
      margin-bottom: 18px;
    }
    .panel-hd {
      padding: 14px 18px; border-bottom: 1px solid var(--line); display: flex; justify-content: space-between; gap: 12px; align-items: center;
      background: rgba(255,255,255,0.02);
    }
    .panel-hd strong { font-size: 13px; text-transform: uppercase; letter-spacing: .08em; }
    .panel-bd { padding: 18px; }
    .graph {
      width: 100%; overflow-x: auto; background: #0a131d; border-radius: 12px; border: 1px solid #1a2737;
    }
    svg { display: block; min-width: 100%; height: auto; }
    .node rect {
      fill: #0f1a27; stroke: var(--line); stroke-width: 1.5;
    }
    .node.running rect { stroke: rgba(52,211,153,0.9); fill: rgba(52,211,153,0.08); }
    .node.failed rect { stroke: rgba(251,113,133,0.95); fill: rgba(251,113,133,0.09); }
    .node.stopped rect { stroke: rgba(251,191,36,0.92); fill: rgba(251,191,36,0.08); }
    .node.pending rect { stroke: #31455f; }
    .node text { fill: var(--text); }
    .node .kind { fill: var(--muted); font-size: 11px; }
    .node .stats { fill: var(--muted); font-size: 11px; }
    .edge { stroke: rgba(140,161,185,0.42); stroke-width: 1.8; fill: none; }
    .edge.broadcast { stroke-dasharray: 6 5; }
    .edge.round_robin { stroke: rgba(116,214,255,0.55); }
    .edge.hash { stroke: rgba(251,191,36,0.55); }
    table { width: 100%; border-collapse: collapse; }
    th, td { padding: 10px 8px; border-bottom: 1px solid #1f2e41; text-align: left; vertical-align: top; }
    th { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: .06em; }
    .tag { display: inline-flex; align-items: center; gap: 6px; padding: 3px 8px; border-radius: 999px; border: 1px solid var(--line); }
    .tag.running { border-color: rgba(52,211,153,0.6); color: #8ef0c8; }
    .tag.failed { border-color: rgba(251,113,133,0.6); color: #ffb2bf; }
    .tag.stopped { border-color: rgba(251,191,36,0.6); color: #ffe3a0; }
    .tag.pending { color: var(--muted); }
    .labels { color: var(--muted); font-size: 12px; }
    .labels span { display: inline-block; margin-right: 8px; }
    @media (max-width: 1100px) { .grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
    @media (max-width: 680px) { .grid { grid-template-columns: 1fr; } .top { flex-direction: column; } }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="top">
      <div>
        <h1>{{if .Title}}{{.Title}}{{else}}streamlet runtime{{end}}</h1>
        <div class="meta">
          <span class="badge"><span class="dot {{if .Snapshot.Running}}running{{else if .Snapshot.Error}}failed{{else}}stopped{{end}}"></span>{{if .Snapshot.Running}}running{{else if .Snapshot.Error}}failed{{else}}stopped{{end}}</span>
          <span class="badge">started {{if .Snapshot.StartedAt.IsZero}}n/a{{else}}{{.Snapshot.StartedAt.Format "15:04:05"}}{{end}}</span>
          <span class="badge">finished {{if .Snapshot.FinishedAt.IsZero}}n/a{{else}}{{.Snapshot.FinishedAt.Format "15:04:05"}}{{end}}</span>
          {{if .Snapshot.Error}}<span class="badge">error {{.Snapshot.Error}}</span>{{end}}
        </div>
      </div>
      <div class="badge">auto refresh 2s</div>
    </div>

    <div class="grid">
      <div class="card"><div class="label">Running</div><div class="value">{{.Running}}</div></div>
      <div class="card"><div class="label">Failed</div><div class="value">{{.Failed}}</div></div>
      <div class="card"><div class="label">Queue depth</div><div class="value">{{.TotalDepth}}</div></div>
      <div class="card"><div class="label">Nodes</div><div class="value">{{.NodeCount}}</div></div>
      <div class="card"><div class="label">Edges</div><div class="value">{{.EdgeCount}}</div></div>
      <div class="card"><div class="label">Sources</div><div class="value">{{.SourceCount}}</div></div>
      <div class="card"><div class="label">Processors</div><div class="value">{{.ProcCount}}</div></div>
      <div class="card"><div class="label">Sinks</div><div class="value">{{.SinkCount}}</div></div>
    </div>

    <section class="panel">
      <div class="panel-hd"><strong>Topology</strong><span>{{len .Nodes}} nodes · {{len .Edges}} edges</span></div>
      <div class="panel-bd">
        <div class="graph">
          <svg viewBox="0 0 {{graphWidth .Nodes}} {{graphHeight .Nodes}}" role="img" aria-label="stream topology graph">
            <defs>
              <marker id="arrow" markerWidth="10" markerHeight="10" refX="8" refY="3" orient="auto" markerUnits="strokeWidth">
                <path d="M0,0 L0,6 L8,3 z" fill="rgba(140,161,185,0.5)"></path>
              </marker>
            </defs>
            {{range .Edges}}
            <path class="edge {{.Mode}}" d="M {{.X1}} {{.Y1}} C {{add .X1 60}} {{.Y1}}, {{sub .X2 60}} {{.Y2}}, {{.X2}} {{.Y2}}" marker-end="url(#arrow)"></path>
            {{end}}
            {{range .Nodes}}
            <g class="node {{.StateClass}}" transform="translate({{.X}}, {{.Y}})">
              <rect width="{{.W}}" height="{{.H}}" rx="12"></rect>
              <text x="14" y="24" font-size="14" font-weight="700">{{.Name}}</text>
              <text class="kind" x="14" y="42">{{.Kind}} · {{.State}}</text>
              <text class="stats" x="14" y="60">in {{.In}} · out {{.Out}} · err {{.Errors}}</text>
              <text class="stats" x="14" y="78">queue {{.QueueDepth}} / {{.QueueSize}} · parallel {{.Parallelism}}</text>
              {{if .Labels}}
              <text class="stats" x="14" y="96">{{range $i, $label := .Labels}}{{if $i}}  {{end}}{{$label.Key}}={{$label.Value}}{{end}}</text>
              {{end}}
            </g>
            {{end}}
          </svg>
        </div>
      </div>
    </section>

    <section class="panel">
      <div class="panel-hd"><strong>Task Status</strong><span>queue depth, counters and state</span></div>
      <div class="panel-bd">
        <table>
          <thead>
            <tr>
              <th>Node</th>
              <th>Kind</th>
              <th>Status</th>
              <th>In</th>
              <th>Out</th>
              <th>Queue</th>
              <th>Errors</th>
              <th>Parallelism</th>
            </tr>
          </thead>
          <tbody>
            {{range .Nodes}}
            <tr>
              <td>
                <div style="font-weight:600">{{.Name}}</div>
                {{if .Labels}}<div style="color:var(--muted); font-size:12px; margin-top:4px">{{range $i, $label := .Labels}}{{if $i}} · {{end}}{{$label.Key}}={{$label.Value}}{{end}}</div>{{end}}
              </td>
              <td>{{.Kind}}</td>
              <td>
                <span class="tag {{.StateClass}}">{{.State}}</span>
                {{if .LastError}}<div style="color:var(--bad); font-size:12px; margin-top:4px">{{.LastError}}</div>{{end}}
              </td>
              <td>{{.In}}</td>
              <td>{{.Out}}</td>
              <td>{{.QueueDepth}} / {{.QueueSize}}</td>
              <td>{{.Errors}}</td>
              <td>{{.Parallelism}}</td>
            </tr>
            {{end}}
          </tbody>
        </table>
      </div>
    </section>
  </div>
</body>
</html>`

func graphWidth(nodes []nodeView) int {
	maxX := 1200
	for _, node := range nodes {
		if x := node.X + node.W + 64; x > maxX {
			maxX = x
		}
	}
	return maxX
}

func graphHeight(nodes []nodeView) int {
	maxY := 280
	for _, node := range nodes {
		if y := node.Y + node.H + 48; y > maxY {
			maxY = y
		}
	}
	return maxY
}

func add(value, delta int) int { return value + delta }
func sub(value, delta int) int { return value - delta }
