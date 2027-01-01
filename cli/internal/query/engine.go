// SPDX-License-Identifier: BUSL-1.1
package query

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ColumnMeta describes one result column for UI rendering and charting.
type ColumnMeta struct {
	Name string `json:"name"`
	Type string `json:"type"` // "string", "number", "boolean", "json", "null"
}

// ChartSuggestion recommends a default visualization for a query result.
type ChartSuggestion struct {
	Type   string `json:"type"` // "bar", "donut", "line", "scatter", "table"
	XField string `json:"x_field,omitempty"`
	YField string `json:"y_field,omitempty"`
}

// Result is the structured output of executing a TowerQL query.
type Result struct {
	SQL            string           `json:"sql"`
	Columns        []ColumnMeta     `json:"columns"`
	Rows           [][]any          `json:"rows"`
	TotalScanned   int              `json:"total_scanned"`
	TotalMatched   int              `json:"total_matched"`
	ReturnedRows   int              `json:"returned_rows"`
	Truncated      bool             `json:"truncated"`
	NodesQueried   []string         `json:"nodes_queried"`
	ElapsedMs      float64          `json:"elapsed_ms"`
	ScanMs         float64          `json:"scan_ms"`
	Cached         bool             `json:"cached"`
	SuggestedChart ChartSuggestion  `json:"suggested_chart"`
	Profile        *DatasetProfile  `json:"profile,omitempty"`
}

var starColumns = []string{"key", "namespace", "value_type", "value", "bytes", "ttl_sec", "slot", "partition", "node"}

// Execute parses and runs a TowerQL query (SELECT / SHOW / DESCRIBE) against a Snapshot.
func Execute(sql string, snap *Snapshot, cached bool, includeProfile bool) (*Result, error) {
	if metaRes, handled, err := TryExecuteMetadata(sql, snap, snap.Info, snap.Topology, cached, includeProfile); handled {
		return metaRes, err
	}
	start := time.Now()
	q, err := Parse(sql)
	if err != nil {
		return nil, err
	}

	// Filter by FROM namespace and WHERE clause.
	matched := make([]*LiveRecord, 0, len(snap.Records))
	fromNS := ""
	if q.From != "" && q.From != "*" {
		fromNS = q.From
	}
	for i := range snap.Records {
		r := &snap.Records[i]
		if fromNS != "" && !strings.EqualFold(r.Namespace, fromNS) {
			continue
		}
		if q.Where != nil {
			val, err := evalRowExpr(q.Where, r, nil)
			if err != nil {
				return nil, err
			}
			if !toBool(val) {
				continue
			}
		}
		matched = append(matched, r)
	}

	isAgg := len(q.GroupBy) > 0 || selectHasAggregate(q.Select)
	var colNames []string
	var rows [][]any

	if isAgg {
		colNames, rows, err = executeAggregate(q, matched)
		if err != nil {
			return nil, err
		}
	} else {
		colNames, rows, err = executeProjection(q, matched)
		if err != nil {
			return nil, err
		}
	}

	if q.Distinct {
		rows = deduplicateRows(rows)
	}

	// Apply OFFSET and LIMIT
	totalMatched := len(matched)
	if isAgg {
		totalMatched = len(rows)
	}
	if q.Offset > 0 {
		if q.Offset >= len(rows) {
			rows = [][]any{}
		} else {
			rows = rows[q.Offset:]
		}
	}
	limit := q.Limit
	if !q.HasLimit {
		limit = 500
	}
	truncated := snap.Truncated
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
		truncated = true
	}

	cols := inferColumnTypes(colNames, rows)
	suggested := suggestChart(cols, rows)

	if rows == nil {
		rows = [][]any{}
	}
	nodes := snap.NodesQueried
	if nodes == nil {
		nodes = []string{}
	}

	res := &Result{
		SQL:            strings.TrimSpace(sql),
		Columns:        cols,
		Rows:           rows,
		TotalScanned:   len(snap.Records),
		TotalMatched:   totalMatched,
		ReturnedRows:   len(rows),
		Truncated:      truncated,
		NodesQueried:   nodes,
		ElapsedMs:      float64(time.Since(start).Microseconds()) / 1000.0,
		ScanMs:         snap.ScanMs,
		Cached:         cached,
		SuggestedChart: suggested,
	}
	if includeProfile {
		p := snap.Profile
		res.Profile = &p
	}
	return res, nil
}

func selectHasAggregate(items []SelectItem) bool {
	for _, it := range items {
		if !it.Star && exprHasAggregate(it.Expr) {
			return true
		}
	}
	return false
}

func exprHasAggregate(e Expr) bool {
	switch n := e.(type) {
	case *CallExpr:
		if isAggregateFunc(n.Name) {
			return true
		}
		for _, a := range n.Args {
			if exprHasAggregate(a) {
				return true
			}
		}
	case *BinaryExpr:
		return exprHasAggregate(n.Left) || exprHasAggregate(n.Right)
	case *UnaryExpr:
		return exprHasAggregate(n.Expr)
	case *InExpr:
		return exprHasAggregate(n.Left)
	case *IsNullExpr:
		return exprHasAggregate(n.Expr)
	}
	return false
}

func isAggregateFunc(name string) bool {
	switch name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "P50", "P95", "P99":
		return true
	}
	return false
}

func selectColName(it SelectItem, idx int) string {
	if it.Alias != "" {
		return it.Alias
	}
	if it.Expr != nil {
		switch e := it.Expr.(type) {
		case *IdentExpr:
			return strings.ToLower(e.Name)
		case *JSONPathExpr:
			return e.Path
		case *CallExpr:
			if e.Star {
				return strings.ToLower(e.Name)
			}
			return strings.ToLower(e.Name) + "_" + strconv.Itoa(idx+1)
		default:
			return e.String()
		}
	}
	return fmt.Sprintf("col_%d", idx+1)
}

func executeProjection(q *Query, matched []*LiveRecord) ([]string, [][]any, error) {
	// Expand SELECT *
	var expanded []SelectItem
	for _, it := range q.Select {
		if it.Star {
			for _, col := range starColumns {
				expanded = append(expanded, SelectItem{Expr: &IdentExpr{Name: col}, Alias: col})
			}
		} else {
			expanded = append(expanded, it)
		}
	}

	colNames := make([]string, len(expanded))
	for i, it := range expanded {
		colNames[i] = selectColName(it, i)
	}

	type rowWithRec struct {
		row   []any
		rec   *LiveRecord
		alias map[string]any
	}
	items := make([]rowWithRec, 0, len(matched))
	for _, r := range matched {
		row := make([]any, len(expanded))
		amap := make(map[string]any, len(expanded))
		for i, it := range expanded {
			v, err := evalRowExpr(it.Expr, r, amap)
			if err != nil {
				return nil, nil, err
			}
			row[i] = v
			amap[strings.ToLower(colNames[i])] = v
		}
		items = append(items, rowWithRec{row: row, rec: r, alias: amap})
	}

	if len(q.OrderBy) > 0 {
		var sortErr error
		sort.SliceStable(items, func(i, j int) bool {
			if sortErr != nil {
				return false
			}
			for _, ob := range q.OrderBy {
				va, err := evalRowExpr(ob.Expr, items[i].rec, items[i].alias)
				if err != nil {
					sortErr = err
					return false
				}
				vb, err := evalRowExpr(ob.Expr, items[j].rec, items[j].alias)
				if err != nil {
					sortErr = err
					return false
				}
				cmp := compareValues(va, vb)
				if cmp != 0 {
					if ob.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
		if sortErr != nil {
			return nil, nil, sortErr
		}
	}

	rows := make([][]any, len(items))
	for i, it := range items {
		rows[i] = it.row
	}
	return colNames, rows, nil
}

func executeAggregate(q *Query, matched []*LiveRecord) ([]string, [][]any, error) {
	type groupBucket struct {
		keyVals []any
		recs    []*LiveRecord
	}

	var order []string
	buckets := make(map[string]*groupBucket)

	if len(q.GroupBy) == 0 {
		order = []string{"__all__"}
		buckets["__all__"] = &groupBucket{recs: matched}
	} else {
		for _, r := range matched {
			vals := make([]any, len(q.GroupBy))
			var kb strings.Builder
			for i, ge := range q.GroupBy {
				v, err := evalRowExpr(ge, r, nil)
				if err != nil {
					return nil, nil, err
				}
				vals[i] = v
				if i > 0 {
					kb.WriteByte('\x1f')
				}
				kb.WriteString(valueKey(v))
			}
			key := kb.String()
			b := buckets[key]
			if b == nil {
				b = &groupBucket{keyVals: vals}
				buckets[key] = b
				order = append(order, key)
			}
			b.recs = append(b.recs, r)
		}
	}

	colNames := make([]string, len(q.Select))
	for i, it := range q.Select {
		colNames[i] = selectColName(it, i)
	}

	type aggRow struct {
		row   []any
		recs  []*LiveRecord
		alias map[string]any
	}
	var aggRows []aggRow
	for _, k := range order {
		b := buckets[k]
		row := make([]any, len(q.Select))
		amap := make(map[string]any, len(q.Select))
		for i, it := range q.Select {
			if it.Star {
				row[i] = int64(len(b.recs))
				continue
			}
			v, err := evalAggExpr(it.Expr, b.recs, amap)
			if err != nil {
				return nil, nil, err
			}
			row[i] = v
			amap[strings.ToLower(colNames[i])] = v
		}
		if q.Having != nil {
			hv, err := evalAggExpr(q.Having, b.recs, amap)
			if err != nil {
				return nil, nil, err
			}
			if !toBool(hv) {
				continue
			}
		}
		aggRows = append(aggRows, aggRow{row: row, recs: b.recs, alias: amap})
	}

	if len(q.OrderBy) > 0 {
		var sortErr error
		sort.SliceStable(aggRows, func(i, j int) bool {
			if sortErr != nil {
				return false
			}
			for _, ob := range q.OrderBy {
				va, err := evalAggExpr(ob.Expr, aggRows[i].recs, aggRows[i].alias)
				if err != nil {
					sortErr = err
					return false
				}
				vb, err := evalAggExpr(ob.Expr, aggRows[j].recs, aggRows[j].alias)
				if err != nil {
					sortErr = err
					return false
				}
				cmp := compareValues(va, vb)
				if cmp != 0 {
					if ob.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
		if sortErr != nil {
			return nil, nil, sortErr
		}
	}

	rows := make([][]any, len(aggRows))
	for i, ar := range aggRows {
		rows[i] = ar.row
	}
	return colNames, rows, nil
}

func evalRowExpr(e Expr, r *LiveRecord, aliases map[string]any) (any, error) {
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Value, nil
	case *JSONPathExpr:
		if r == nil {
			return nil, nil
		}
		v, ok := r.ExtractJSONPath(n.Path)
		if !ok {
			return nil, nil
		}
		return v, nil
	case *IdentExpr:
		low := strings.ToLower(n.Name)
		if aliases != nil {
			if v, ok := aliases[low]; ok {
				return v, nil
			}
		}
		if r == nil {
			return nil, nil
		}
		switch low {
		case "key":
			return r.Key, nil
		case "value":
			return r.Value, nil
		case "namespace", "ns":
			return r.Namespace, nil
		case "value_type", "type":
			return r.ValueType, nil
		case "bytes", "size":
			return r.Bytes, nil
		case "key_bytes":
			return r.KeyBytes, nil
		case "expires_ms":
			return int64(r.ExpiresMs), nil
		case "ttl_ms":
			return r.TTLMs, nil
		case "ttl_sec", "ttl":
			return math.Round(r.TTLSec*100) / 100, nil
		case "slot":
			return r.Slot, nil
		case "partition", "pid":
			return r.Partition, nil
		case "node", "node_id":
			return r.NodeID, nil
		default:
			// Convenient fallback: try top-level JSON field if record is JSON
			if v, ok := r.ExtractJSONPath("$." + n.Name); ok {
				return v, nil
			}
			return nil, nil
		}
	case *UnaryExpr:
		v, err := evalRowExpr(n.Expr, r, aliases)
		if err != nil {
			return nil, err
		}
		switch n.Op {
		case "NOT":
			return !toBool(v), nil
		case "-":
			if f, ok := toFloat(v); ok {
				return -f, nil
			}
			return nil, nil
		}
	case *IsNullExpr:
		v, err := evalRowExpr(n.Expr, r, aliases)
		if err != nil {
			return nil, err
		}
		if n.Not {
			return v != nil, nil
		}
		return v == nil, nil
	case *InExpr:
		lv, err := evalRowExpr(n.Left, r, aliases)
		if err != nil {
			return nil, err
		}
		found := false
		for _, ve := range n.Values {
			rv, err := evalRowExpr(ve, r, aliases)
			if err != nil {
				return nil, err
			}
			if compareValues(lv, rv) == 0 {
				found = true
				break
			}
		}
		if n.Not {
			return !found, nil
		}
		return found, nil
	case *BinaryExpr:
		return evalBinary(n.Op, func() (any, error) { return evalRowExpr(n.Left, r, aliases) },
			func() (any, error) { return evalRowExpr(n.Right, r, aliases) })
	case *CallExpr:
		return evalScalarCall(n, func(arg Expr) (any, error) { return evalRowExpr(arg, r, aliases) })
	}
	return nil, nil
}

func evalAggExpr(e Expr, recs []*LiveRecord, aliases map[string]any) (any, error) {
	switch n := e.(type) {
	case *CallExpr:
		if isAggregateFunc(n.Name) {
			return evalAggregateCall(n, recs)
		}
		return evalScalarCall(n, func(arg Expr) (any, error) { return evalAggExpr(arg, recs, aliases) })
	case *BinaryExpr:
		return evalBinary(n.Op, func() (any, error) { return evalAggExpr(n.Left, recs, aliases) },
			func() (any, error) { return evalAggExpr(n.Right, recs, aliases) })
	case *UnaryExpr:
		v, err := evalAggExpr(n.Expr, recs, aliases)
		if err != nil {
			return nil, err
		}
		if n.Op == "NOT" {
			return !toBool(v), nil
		}
		if n.Op == "-" {
			if f, ok := toFloat(v); ok {
				return -f, nil
			}
		}
		return nil, nil
	case *IsNullExpr:
		v, err := evalAggExpr(n.Expr, recs, aliases)
		if err != nil {
			return nil, err
		}
		if n.Not {
			return v != nil, nil
		}
		return v == nil, nil
	default:
		// Check alias first, else evaluate against first representative record of the group
		if id, ok := e.(*IdentExpr); ok && aliases != nil {
			if v, exists := aliases[strings.ToLower(id.Name)]; exists {
				return v, nil
			}
		}
		if len(recs) == 0 {
			return nil, nil
		}
		return evalRowExpr(e, recs[0], aliases)
	}
}

func evalAggregateCall(call *CallExpr, recs []*LiveRecord) (any, error) {
	if call.Name == "COUNT" {
		if call.Star {
			return int64(len(recs)), nil
		}
		if len(call.Args) != 1 {
			return nil, fmt.Errorf("COUNT expects 1 argument")
		}
		seen := make(map[string]struct{})
		var count int64
		for _, r := range recs {
			v, err := evalRowExpr(call.Args[0], r, nil)
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if call.Distinct {
				k := valueKey(v)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
			}
			count++
		}
		return count, nil
	}

	if len(call.Args) != 1 {
		return nil, fmt.Errorf("%s expects 1 argument", call.Name)
	}

	var nums []float64
	var vals []any
	for _, r := range recs {
		v, err := evalRowExpr(call.Args[0], r, nil)
		if err != nil {
			return nil, err
		}
		if v == nil {
			continue
		}
		vals = append(vals, v)
		if f, ok := toFloat(v); ok {
			nums = append(nums, f)
		}
	}

	switch call.Name {
	case "SUM":
		var sum float64
		for _, f := range nums {
			sum += f
		}
		return roundSmart(sum), nil
	case "AVG":
		if len(nums) == 0 {
			return nil, nil
		}
		var sum float64
		for _, f := range nums {
			sum += f
		}
		return roundSmart(sum / float64(len(nums))), nil
	case "MIN":
		if len(vals) == 0 {
			return nil, nil
		}
		best := vals[0]
		for _, v := range vals[1:] {
			if compareValues(v, best) < 0 {
				best = v
			}
		}
		return best, nil
	case "MAX":
		if len(vals) == 0 {
			return nil, nil
		}
		best := vals[0]
		for _, v := range vals[1:] {
			if compareValues(v, best) > 0 {
				best = v
			}
		}
		return best, nil
	case "P50", "P95", "P99":
		if len(nums) == 0 {
			return nil, nil
		}
		sort.Float64s(nums)
		q := 0.50
		if call.Name == "P95" {
			q = 0.95
		} else if call.Name == "P99" {
			q = 0.99
		}
		idx := int(math.Ceil(q*float64(len(nums)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(nums) {
			idx = len(nums) - 1
		}
		return roundSmart(nums[idx]), nil
	}
	return nil, fmt.Errorf("unsupported aggregate function %s", call.Name)
}

func evalScalarCall(call *CallExpr, evalArg func(Expr) (any, error)) (any, error) {
	args := make([]any, len(call.Args))
	for i, a := range call.Args {
		v, err := evalArg(a)
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	switch call.Name {
	case "LOWER":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		return strings.ToLower(fmt.Sprint(args[0])), nil
	case "UPPER":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		return strings.ToUpper(fmt.Sprint(args[0])), nil
	case "LEN", "LENGTH":
		if len(args) != 1 || args[0] == nil {
			return int64(0), nil
		}
		return int64(len(fmt.Sprint(args[0]))), nil
	case "COALESCE":
		for _, a := range args {
			if a != nil {
				return a, nil
			}
		}
		return nil, nil
	case "ROUND":
		if len(args) < 1 {
			return nil, nil
		}
		f, ok := toFloat(args[0])
		if !ok {
			return nil, nil
		}
		return math.Round(f), nil
	default:
		return nil, fmt.Errorf("unknown function %s", call.Name)
	}
}

func evalBinary(op string, leftFn, rightFn func() (any, error)) (any, error) {
	switch op {
	case "AND":
		lv, err := leftFn()
		if err != nil || !toBool(lv) {
			return false, err
		}
		rv, err := rightFn()
		return toBool(rv), err
	case "OR":
		lv, err := leftFn()
		if err != nil {
			return false, err
		}
		if toBool(lv) {
			return true, nil
		}
		rv, err := rightFn()
		return toBool(rv), err
	}

	lv, err := leftFn()
	if err != nil {
		return nil, err
	}
	rv, err := rightFn()
	if err != nil {
		return nil, err
	}

	switch op {
	case "=":
		return compareValues(lv, rv) == 0, nil
	case "!=", "<>":
		return compareValues(lv, rv) != 0, nil
	case "<":
		return lv != nil && rv != nil && compareValues(lv, rv) < 0, nil
	case "<=":
		return lv != nil && rv != nil && compareValues(lv, rv) <= 0, nil
	case ">":
		return lv != nil && rv != nil && compareValues(lv, rv) > 0, nil
	case ">=":
		return lv != nil && rv != nil && compareValues(lv, rv) >= 0, nil
	case "LIKE", "ILIKE":
		if lv == nil || rv == nil {
			return false, nil
		}
		return matchLike(fmt.Sprint(lv), fmt.Sprint(rv), op == "ILIKE"), nil
	case "=~", "!~":
		if lv == nil || rv == nil {
			return op == "!~", nil
		}
		re, err := regexp.Compile(fmt.Sprint(rv))
		if err != nil {
			return nil, fmt.Errorf("invalid regex %q: %w", fmt.Sprint(rv), err)
		}
		matched := re.MatchString(fmt.Sprint(lv))
		if op == "!~" {
			return !matched, nil
		}
		return matched, nil
	case "+", "-", "*", "/":
		lf, ok1 := toFloat(lv)
		rf, ok2 := toFloat(rv)
		if !ok1 || !ok2 {
			return nil, nil
		}
		switch op {
		case "+":
			return roundSmart(lf + rf), nil
		case "-":
			return roundSmart(lf - rf), nil
		case "*":
			return roundSmart(lf * rf), nil
		case "/":
			if rf == 0 {
				return nil, nil
			}
			return roundSmart(lf / rf), nil
		}
	}
	return nil, fmt.Errorf("unsupported operator %s", op)
}

func matchLike(s, pattern string, fold bool) bool {
	if fold {
		s = strings.ToLower(s)
		pattern = strings.ToLower(pattern)
	}
	var re strings.Builder
	re.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '%':
			re.WriteString(".*")
		case '_':
			re.WriteByte('.')
		default:
			re.WriteString(regexp.QuoteMeta(string(pattern[i])))
		}
	}
	re.WriteString("$")
	ok, _ := regexp.MatchString(re.String(), s)
	return ok
}

func toBool(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case int64:
		return x != 0
	case float64:
		return x != 0
	case string:
		return x != "" && strings.ToLower(x) != "false" && x != "0"
	default:
		return true
	}
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case float64:
		return x, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func compareValues(a, b any) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	if fa, ok1 := toFloat(a); ok1 {
		if fb, ok2 := toFloat(b); ok2 {
			switch {
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			default:
				return 0
			}
		}
	}
	sa, sb := fmt.Sprint(a), fmt.Sprint(b)
	switch {
	case sa < sb:
		return -1
	case sa > sb:
		return 1
	default:
		return 0
	}
}

func valueKey(v any) string {
	if v == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%T:%v", v, v)
}

func roundSmart(f float64) any {
	if math.Abs(f-math.Round(f)) < 1e-9 && math.Abs(f) < 1e15 {
		return int64(math.Round(f))
	}
	return math.Round(f*1000) / 1000
}

func deduplicateRows(rows [][]any) [][]any {
	seen := make(map[string]struct{}, len(rows))
	out := make([][]any, 0, len(rows))
	for _, r := range rows {
		b, _ := json.Marshal(r)
		k := string(b)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, r)
	}
	return out
}

func inferColumnTypes(names []string, rows [][]any) []ColumnMeta {
	cols := make([]ColumnMeta, len(names))
	for i, name := range names {
		colType := "null"
		for _, r := range rows {
			if i >= len(r) || r[i] == nil {
				continue
			}
			switch r[i].(type) {
			case int, int64, uint64, float64:
				colType = "number"
			case bool:
				colType = "boolean"
			case map[string]any, []any:
				colType = "json"
			default:
				colType = "string"
			}
			break
		}
		cols[i] = ColumnMeta{Name: name, Type: colType}
	}
	return cols
}

func suggestChart(cols []ColumnMeta, rows [][]any) ChartSuggestion {
	if len(rows) == 0 || len(cols) < 2 {
		return ChartSuggestion{Type: "table"}
	}
	var strCols, numCols []string
	for _, c := range cols {
		if c.Type == "number" {
			numCols = append(numCols, c.Name)
		} else if c.Type == "string" || c.Type == "boolean" {
			strCols = append(strCols, c.Name)
		}
	}
	if len(strCols) >= 1 && len(numCols) >= 1 {
		if len(rows) <= 8 && len(numCols) == 1 {
			return ChartSuggestion{Type: "donut", XField: strCols[0], YField: numCols[0]}
		}
		return ChartSuggestion{Type: "bar", XField: strCols[0], YField: numCols[0]}
	}
	if len(numCols) >= 2 {
		return ChartSuggestion{Type: "scatter", XField: numCols[0], YField: numCols[1]}
	}
	return ChartSuggestion{Type: "table"}
}

// ToCSV serializes a query result into CSV bytes.
func (r *Result) ToCSV() ([]byte, error) {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	header := make([]string, len(r.Columns))
	for i, c := range r.Columns {
		header[i] = c.Name
	}
	if err := w.Write(header); err != nil {
		return nil, err
	}
	for _, row := range r.Rows {
		rec := make([]string, len(row))
		for i, cell := range row {
			if cell == nil {
				rec[i] = ""
			} else if _, isObj := cell.(map[string]any); isObj {
				b, _ := json.Marshal(cell)
				rec[i] = string(b)
			} else if _, isArr := cell.([]any); isArr {
				b, _ := json.Marshal(cell)
				rec[i] = string(b)
			} else {
				rec[i] = fmt.Sprint(cell)
			}
		}
		if err := w.Write(rec); err != nil {
			return nil, err
		}
	}
	w.Flush()
	return buf.Bytes(), w.Error()
}

// ToObjects converts rows into []map[string]any for JSON CLI output.
func (r *Result) ToObjects() []map[string]any {
	out := make([]map[string]any, len(r.Rows))
	for i, row := range r.Rows {
		m := make(map[string]any, len(r.Columns))
		for j, col := range r.Columns {
			if j < len(row) {
				m[col.Name] = row[j]
			}
		}
		out[i] = m
	}
	return out
}
