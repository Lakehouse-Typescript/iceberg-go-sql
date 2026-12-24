package icebergsql

// Expressions retain their syntax until the binder resolves names and types.
type expression struct {
	kind        string
	name        string
	path        []string
	value       any
	args        []*expression
	query       *query
	typ         Type
	distinct    bool
	filter      *expression
	window      *windowSpec
	ignoreNulls bool
}

type windowSpec struct {
	partition []*expression
	order     []sortItem
	frame     *windowFrame
}

type windowFrame struct {
	unit       string
	start, end frameBound
}

type frameBound struct {
	kind   string
	offset *expression
}

type sortItem struct {
	expr       *expression
	desc       bool
	nullsFirst *bool
}

type selectItem struct {
	expr    *expression
	alias   string
	aliases []string
}

type query struct {
	ctes          []commonTable
	recursive     bool
	body          queryBody
	order         []sortItem
	limit, offset *expression
}

type commonTable struct {
	name              string
	columns           []string
	query             *query
	maxRecursionLevel *int64
}

type queryBody interface{ queryBody() }

type selectCore struct {
	distinct  bool
	items     []selectItem
	from      *relation
	where     *expression
	group     []*expression
	groupSets [][]*expression
	having    *expression
}

func (*selectCore) queryBody() {}

type valuesCore struct{ rows [][]*expression }

func (*valuesCore) queryBody() {}

type setOperation struct {
	op          string
	all         bool
	left, right *query
}

func (*setOperation) queryBody() {}
func (*query) queryBody()        {}

type relation struct {
	name        []string
	alias       string
	columns     []string
	subquery    *query
	left, right *relation
	join        string
	natural     bool
	on          *expression
	using       []string
	snapshot    *snapshotSelector
	rangeSpec   *snapshotRangeSpec
	generator   *generatorSpec
}

type generatorSpec struct {
	name       string
	args       []*expression
	ordinality bool
	outer      bool
}

type snapshotSelector struct {
	kind  string
	value *expression
}

type snapshotRangeSpec struct {
	changes        bool
	start, end     *expression
	computeUpdates *expression
}

type statement interface{ statement() }

type useStatement struct {
	catalog bool
	name    []string
}

func (*useStatement) statement() {}

func (*query) statement() {}

type explainStatement struct {
	query   *query
	analyze bool
}

func (*explainStatement) statement() {}

type callStatement struct {
	name []string
	args []callArgument
}

type callArgument struct {
	name  string
	value *expression
}

func (*callStatement) statement() {}

type inspectStatement struct {
	action   string
	name     []string
	pattern  *string
	property *string
	extended bool
}

func (*inspectStatement) statement() {}

type insertStatement struct {
	target    []string
	columns   []string
	overwrite bool
	source    *query
}

func (*insertStatement) statement() {}

type assignment struct {
	column []string
	value  *expression
}

type updateStatement struct {
	target      *relation
	assignments []assignment
	where       *expression
}

func (*updateStatement) statement() {}

type deleteStatement struct {
	target *relation
	where  *expression
}

func (*deleteStatement) statement() {}

type mergeAction struct {
	match       string
	condition   *expression
	action      string
	assignments []assignment
	columns     []string
	values      []*expression
	star        bool
}

type mergeStatement struct {
	target, source *relation
	on             *expression
	actions        []mergeAction
}

func (*mergeStatement) statement() {}

type ddlStatement struct {
	action                string
	name                  []string
	columns               []Column
	defaults              map[int]*expression
	ifExists, ifNotExists bool
	purge                 bool
	location              string
	properties            map[string]string
	unsetProperties       []string
	partitions            []partitionField
	query                 *query
	viewSQL               string
	viewColumns           []string
	viewTemporary         bool
	viewReplace           bool
	changes               []schemaChange
	reference             *ReferenceChange
}

func (*ddlStatement) statement() {}

type schemaChange struct {
	action, name, newName string
	typ                   Type
	partition             *partitionField
	names                 []string
	order                 []SortFieldDefinition
	defaultExpr           *expression
}

type partitionField struct {
	transform, source, name string
	width                   int
}
