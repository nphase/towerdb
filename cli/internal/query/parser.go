// SPDX-License-Identifier: BUSL-1.1
package query

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// Query is the parsed AST of a TowerQL SELECT statement.
type Query struct {
	Distinct bool
	Select   []SelectItem
	From     string // "*" or namespace name
	Where    Expr
	GroupBy  []Expr
	Having   Expr
	OrderBy  []OrderItem
	Limit    int
	HasLimit bool
	Offset   int
}

// SelectItem represents one projection expression with optional alias.
type SelectItem struct {
	Star  bool
	Expr  Expr
	Alias string
}

// OrderItem represents one ORDER BY expression and direction.
type OrderItem struct {
	Expr Expr
	Desc bool
}

// Expr is any TowerQL expression node.
type Expr interface {
	exprNode()
	String() string
}

type IdentExpr struct{ Name string }
type JSONPathExpr struct{ Path string }
type LiteralExpr struct{ Value any }
type UnaryExpr struct {
	Op   string
	Expr Expr
}
type BinaryExpr struct {
	Op    string
	Left  Expr
	Right Expr
}
type CallExpr struct {
	Name     string
	Distinct bool
	Star     bool
	Args     []Expr
}
type InExpr struct {
	Left   Expr
	Not    bool
	Values []Expr
}
type IsNullExpr struct {
	Expr Expr
	Not  bool
}

func (e *IdentExpr) exprNode()    {}
func (e *JSONPathExpr) exprNode() {}
func (e *LiteralExpr) exprNode()  {}
func (e *UnaryExpr) exprNode()    {}
func (e *BinaryExpr) exprNode()   {}
func (e *CallExpr) exprNode()     {}
func (e *InExpr) exprNode()       {}
func (e *IsNullExpr) exprNode()   {}

func (e *IdentExpr) String() string    { return e.Name }
func (e *JSONPathExpr) String() string { return e.Path }
func (e *LiteralExpr) String() string  { return fmt.Sprintf("%v", e.Value) }
func (e *UnaryExpr) String() string    { return fmt.Sprintf("(%s %s)", e.Op, e.Expr.String()) }
func (e *BinaryExpr) String() string   { return fmt.Sprintf("(%s %s %s)", e.Left.String(), e.Op, e.Right.String()) }
func (e *InExpr) String() string       { return e.Left.String() + " IN (...)" }
func (e *IsNullExpr) String() string   { return e.Expr.String() + " IS NULL" }
func (e *CallExpr) String() string {
	if e.Star {
		return fmt.Sprintf("%s(*)", e.Name)
	}
	parts := make([]string, len(e.Args))
	for i, a := range e.Args {
		parts[i] = a.String()
	}
	if e.Distinct {
		return fmt.Sprintf("%s(DISTINCT %s)", e.Name, strings.Join(parts, ", "))
	}
	return fmt.Sprintf("%s(%s)", e.Name, strings.Join(parts, ", "))
}

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokJSONPath
	tokString
	tokNumber
	tokStar
	tokComma
	tokLParen
	tokRParen
	tokOp
	tokSemicolon
)

type token struct {
	kind tokKind
	val  string
	pos  int
}

func lex(input string) ([]token, error) {
	var tokens []token
	i := 0
	n := len(input)
	for i < n {
		c := input[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		// Line comment --
		if c == '-' && i+1 < n && input[i+1] == '-' {
			for i < n && input[i] != '\n' {
				i++
			}
			continue
		}
		start := i
		switch c {
		case '*':
			tokens = append(tokens, token{tokStar, "*", start})
			i++
		case ',':
			tokens = append(tokens, token{tokComma, ",", start})
			i++
		case '(':
			tokens = append(tokens, token{tokLParen, "(", start})
			i++
		case ')':
			tokens = append(tokens, token{tokRParen, ")", start})
			i++
		case ';':
			tokens = append(tokens, token{tokSemicolon, ";", start})
			i++
		case '+', '-', '/':
			tokens = append(tokens, token{tokOp, string(c), start})
			i++
		case '=':
			if i+1 < n && input[i+1] == '~' {
				tokens = append(tokens, token{tokOp, "=~", start})
				i += 2
			} else {
				tokens = append(tokens, token{tokOp, "=", start})
				i++
			}
		case '!':
			if i+1 < n && input[i+1] == '=' {
				tokens = append(tokens, token{tokOp, "!=", start})
				i += 2
			} else if i+1 < n && input[i+1] == '~' {
				tokens = append(tokens, token{tokOp, "!~", start})
				i += 2
			} else {
				return nil, fmt.Errorf("unexpected '!' at position %d", start)
			}
		case '<':
			if i+1 < n && (input[i+1] == '=' || input[i+1] == '>') {
				tokens = append(tokens, token{tokOp, input[i : i+2], start})
				i += 2
			} else {
				tokens = append(tokens, token{tokOp, "<", start})
				i++
			}
		case '>':
			if i+1 < n && input[i+1] == '=' {
				tokens = append(tokens, token{tokOp, ">=", start})
				i += 2
			} else {
				tokens = append(tokens, token{tokOp, ">", start})
				i++
			}
		case '\'', '"':
			quote := c
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				if input[i] == '\\' && i+1 < n {
					i++
					switch input[i] {
					case 'n':
						sb.WriteByte('\n')
					case 't':
						sb.WriteByte('\t')
					case 'r':
						sb.WriteByte('\r')
					default:
						sb.WriteByte(input[i])
					}
					i++
					continue
				}
				if input[i] == quote {
					if i+1 < n && input[i+1] == quote {
						sb.WriteByte(quote)
						i += 2
						continue
					}
					closed = true
					i++
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string literal at position %d", start)
			}
			tokens = append(tokens, token{tokString, sb.String(), start})
		case '$':
			i++
			for i < n && (isIdentChar(input[i]) || input[i] == '.' || input[i] == '[' || input[i] == ']' || input[i] == '-') {
				i++
			}
			tokens = append(tokens, token{tokJSONPath, input[start:i], start})
		default:
			if c >= '0' && c <= '9' {
				hasDot := false
				for i < n && ((input[i] >= '0' && input[i] <= '9') || (input[i] == '.' && !hasDot)) {
					if input[i] == '.' {
						hasDot = true
					}
					i++
				}
				tokens = append(tokens, token{tokNumber, input[start:i], start})
			} else if isIdentStart(c) {
				for i < n && isIdentChar(input[i]) {
					i++
				}
				tokens = append(tokens, token{tokIdent, input[start:i], start})
			} else {
				return nil, fmt.Errorf("unexpected character %q at position %d", c, start)
			}
		}
	}
	tokens = append(tokens, token{tokEOF, "", n})
	return tokens, nil
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentChar(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

type parser struct {
	tokens []token
	pos    int
}

func (p *parser) peek() token { return p.tokens[p.pos] }
func (p *parser) next() token {
	t := p.tokens[p.pos]
	if p.pos < len(p.tokens)-1 {
		p.pos++
	}
	return t
}
func (p *parser) matchKeyword(kw string) bool {
	t := p.peek()
	if t.kind == tokIdent && strings.EqualFold(t.val, kw) {
		p.next()
		return true
	}
	return false
}
func (p *parser) isKeyword(kw string) bool {
	t := p.peek()
	return t.kind == tokIdent && strings.EqualFold(t.val, kw)
}

// Parse parses a TowerQL SELECT query string.
func Parse(input string) (*Query, error) {
	tokens, err := lex(input)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: tokens}
	if !p.matchKeyword("SELECT") {
		return nil, fmt.Errorf("expected SELECT, got %q", p.peek().val)
	}

	q := &Query{From: "*"}
	if p.matchKeyword("DISTINCT") {
		q.Distinct = true
	}

	// SELECT list
	for {
		if p.peek().kind == tokStar {
			p.next()
			q.Select = append(q.Select, SelectItem{Star: true})
		} else {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			alias := ""
			if p.matchKeyword("AS") {
				t := p.next()
				if t.kind != tokIdent && t.kind != tokString {
					return nil, fmt.Errorf("expected alias after AS, got %q", t.val)
				}
				alias = t.val
			} else if p.peek().kind == tokIdent && !isClauseKeyword(p.peek().val) {
				alias = p.next().val
			}
			q.Select = append(q.Select, SelectItem{Expr: expr, Alias: alias})
		}
		if p.peek().kind == tokComma {
			p.next()
			continue
		}
		break
	}

	if len(q.Select) == 0 {
		return nil, fmt.Errorf("SELECT list cannot be empty")
	}

	// Optional FROM (* or namespace)
	if p.matchKeyword("FROM") {
		t := p.next()
		switch t.kind {
		case tokStar:
			q.From = "*"
		case tokIdent, tokString:
			q.From = t.val
		default:
			return nil, fmt.Errorf("expected '*' or namespace after FROM, got %q", t.val)
		}
	}

	if p.matchKeyword("WHERE") {
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		q.Where = expr
	}

	if p.matchKeyword("GROUP") {
		if !p.matchKeyword("BY") {
			return nil, fmt.Errorf("expected BY after GROUP")
		}
		for {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			q.GroupBy = append(q.GroupBy, expr)
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}

	if p.matchKeyword("HAVING") {
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		q.Having = expr
	}

	if p.matchKeyword("ORDER") {
		if !p.matchKeyword("BY") {
			return nil, fmt.Errorf("expected BY after ORDER")
		}
		for {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.matchKeyword("DESC") {
				desc = true
			} else {
				_ = p.matchKeyword("ASC")
			}
			q.OrderBy = append(q.OrderBy, OrderItem{Expr: expr, Desc: desc})
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}

	if p.matchKeyword("LIMIT") {
		t := p.next()
		if t.kind != tokNumber {
			return nil, fmt.Errorf("expected integer after LIMIT, got %q", t.val)
		}
		n, err := strconv.Atoi(t.val)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("invalid LIMIT %q", t.val)
		}
		q.Limit = n
		q.HasLimit = true
	}

	if p.matchKeyword("OFFSET") {
		t := p.next()
		if t.kind != tokNumber {
			return nil, fmt.Errorf("expected integer after OFFSET, got %q", t.val)
		}
		n, err := strconv.Atoi(t.val)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("invalid OFFSET %q", t.val)
		}
		q.Offset = n
	}

	for p.peek().kind == tokSemicolon {
		p.next()
	}
	if p.peek().kind != tokEOF {
		return nil, fmt.Errorf("unexpected token %q at position %d", p.peek().val, p.peek().pos)
	}
	return q, nil
}

func isClauseKeyword(s string) bool {
	switch strings.ToUpper(s) {
	case "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "AND", "OR", "ASC", "DESC":
		return true
	}
	return false
}

func (p *parser) parseExpr() (Expr, error) { return p.parseOr() }

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "OR", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.matchKeyword("NOT") {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", Expr: e}, nil
	}
	return p.parseCompare()
}

func (p *parser) parseCompare() (Expr, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}

	// IS [NOT] NULL
	if p.matchKeyword("IS") {
		not := p.matchKeyword("NOT")
		if !p.matchKeyword("NULL") {
			return nil, fmt.Errorf("expected NULL after IS")
		}
		return &IsNullExpr{Expr: left, Not: not}, nil
	}

	// [NOT] IN (...) / [NOT] LIKE / [NOT] ILIKE
	if p.matchKeyword("NOT") {
		if p.matchKeyword("IN") {
			vals, err := p.parseParenList()
			if err != nil {
				return nil, err
			}
			return &InExpr{Left: left, Not: true, Values: vals}, nil
		}
		if p.matchKeyword("LIKE") {
			right, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			return &UnaryExpr{Op: "NOT", Expr: &BinaryExpr{Op: "LIKE", Left: left, Right: right}}, nil
		}
		if p.matchKeyword("ILIKE") {
			right, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			return &UnaryExpr{Op: "NOT", Expr: &BinaryExpr{Op: "ILIKE", Left: left, Right: right}}, nil
		}
		return nil, fmt.Errorf("expected IN, LIKE, or ILIKE after NOT")
	}

	if p.matchKeyword("IN") {
		vals, err := p.parseParenList()
		if err != nil {
			return nil, err
		}
		return &InExpr{Left: left, Not: false, Values: vals}, nil
	}

	if p.matchKeyword("LIKE") {
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Op: "LIKE", Left: left, Right: right}, nil
	}

	if p.matchKeyword("ILIKE") {
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		return &BinaryExpr{Op: "ILIKE", Left: left, Right: right}, nil
	}

	if p.peek().kind == tokOp {
		switch p.peek().val {
		case "=", "!=", "<>", "<", "<=", ">", ">=", "=~", "!~":
			op := p.next().val
			right, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			return &BinaryExpr{Op: op, Left: left, Right: right}, nil
		}
	}

	return left, nil
}

func (p *parser) parseParenList() ([]Expr, error) {
	if p.peek().kind != tokLParen {
		return nil, fmt.Errorf("expected '(' after IN")
	}
	p.next()
	var vals []Expr
	for p.peek().kind != tokRParen && p.peek().kind != tokEOF {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		vals = append(vals, e)
		if p.peek().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if p.peek().kind != tokRParen {
		return nil, fmt.Errorf("expected ')' to close IN list")
	}
	p.next()
	return vals, nil
}

func (p *parser) parseAdd() (Expr, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokOp && (p.peek().val == "+" || p.peek().val == "-") {
		op := p.next().val
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseMul() (Expr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for (p.peek().kind == tokStar) || (p.peek().kind == tokOp && p.peek().val == "/") {
		op := p.next().val
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parsePrimary() (Expr, error) {
	t := p.peek()
	switch t.kind {
	case tokOp:
		if t.val == "-" {
			p.next()
			e, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			return &UnaryExpr{Op: "-", Expr: e}, nil
		}
	case tokLParen:
		p.next()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tokRParen {
			return nil, fmt.Errorf("expected ')' at position %d", p.peek().pos)
		}
		p.next()
		return e, nil
	case tokString:
		p.next()
		return &LiteralExpr{Value: t.val}, nil
	case tokNumber:
		p.next()
		if strings.Contains(t.val, ".") {
			f, err := strconv.ParseFloat(t.val, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid float %q", t.val)
			}
			return &LiteralExpr{Value: f}, nil
		}
		n, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid integer %q", t.val)
		}
		return &LiteralExpr{Value: n}, nil
	case tokJSONPath:
		p.next()
		return &JSONPathExpr{Path: t.val}, nil
	case tokIdent:
		p.next()
		up := strings.ToUpper(t.val)
		switch up {
		case "TRUE":
			return &LiteralExpr{Value: true}, nil
		case "FALSE":
			return &LiteralExpr{Value: false}, nil
		case "NULL":
			return &LiteralExpr{Value: nil}, nil
		}
		// Function call
		if p.peek().kind == tokLParen {
			p.next()
			call := &CallExpr{Name: up}
			if p.peek().kind == tokStar {
				p.next()
				call.Star = true
			} else if p.peek().kind != tokRParen {
				if p.matchKeyword("DISTINCT") {
					call.Distinct = true
				}
				for {
					arg, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					call.Args = append(call.Args, arg)
					if p.peek().kind == tokComma {
						p.next()
						continue
					}
					break
				}
			}
			if p.peek().kind != tokRParen {
				return nil, fmt.Errorf("expected ')' after %s(...)", up)
			}
			p.next()
			return call, nil
		}
		return &IdentExpr{Name: t.val}, nil
	}
	return nil, fmt.Errorf("unexpected token %q at position %d", t.val, t.pos)
}
