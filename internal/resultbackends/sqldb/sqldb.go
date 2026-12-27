// Package sqldb is a general SQL DB backend implementation that takes an stdlib
// sql.DB connection and creates tables and writes results to it.
// It has explicit support for MySQL and PostGres for handling differences in
// SQL dialects, but should ideally work with any standard SQL backend.
package sqldb

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/zerodha/dungbeetle/v2/models"
)

const (
	dbTypePostgres = "postgres"
	dbTypeMysql    = "mysql"
)

// Opt represents SQL DB backend's options.
type Opt struct {
	DBType         string
	ResultsTable   string
	UnloggedTables bool
}

// SqlDB represents the SqlDB backend.
type SqlDB struct {
	db     *sql.DB
	opt    Opt
	logger *slog.Logger

	// The result schemas (CREATE TABLE ...) are dynamically
	// generated everytime queries are executed based on their result columns.
	// They're cached here so as to avoid repetetive generation.
	resTableSchemas map[string]insertSchema
	schemaMutex     sync.RWMutex
}

// SQLDBResultSet represents a writer that saves results
// to a sqlDB backend.
type SQLDBResultSet struct {
	jobID       string
	taskName    string
	colsWritten bool
	cols        []string
	rows        [][]byte
	tx          *sql.Tx
	tbl         string

	backend *SqlDB
}

// insertSchema contains the generated SQL for creating tables
// and inserting rows.
type insertSchema struct {
	dropTable   string
	createTable string
	insertRow   string
}

// NewSQLBackend returns a new sqlDB result backend instance.
func NewSQLBackend(db *sql.DB, opt Opt, lo *slog.Logger) (*SqlDB, error) {
	s := SqlDB{
		db:              db,
		opt:             opt,
		resTableSchemas: make(map[string]insertSchema),
		schemaMutex:     sync.RWMutex{},
		logger:          lo,
	}

	// Config.
	if opt.ResultsTable != "" {
		s.opt.ResultsTable = opt.ResultsTable
	} else {
		s.opt.ResultsTable = "results_%s"
	}

	return &s, nil
}

// NewResultSet returns a new instance of an sqlDB result writer.
// A new instance should be acquired for every individual job result
// to be written to the backend and then thrown away.
func (s *SqlDB) NewResultSet(jobID, taskName string, ttl time.Duration) (models.ResultSet, error) {
	tbl := fmt.Sprintf(s.opt.ResultsTable, jobID)

	// PostgreSQL truncates long names, which can result in ID collisions.
	if s.opt.DBType == dbTypePostgres && len(tbl) > 63 {
		return nil, errors.New("results table name exceeds 63 bytes")
	}

	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}

	return &SQLDBResultSet{
		jobID:    jobID,
		taskName: taskName,
		backend:  s,
		tbl:      tbl,
		tx:       tx,
	}, nil
}

// RegisterColTypes registers the column types of a particular taskName's result set.
// Internally, it translates sql types into the simpler sqlDB (SQLite 3) types,
// creates a CREATE TABLE() schema for the results table with the structure of the
// particular taskName, and caches it be used for every subsequent result db creation
// and population. This should only be called once for each kind of taskName.
func (w *SQLDBResultSet) RegisterColTypes(cols []string, colTypes []*sql.ColumnType) error {
	if w.IsColTypesRegistered() {
		return errors.New("column types are already registered")
	}

	w.cols = make([]string, len(cols))
	copy(w.cols, cols)

	// Create the insert statement.
	// INSERT INTO xxx (col1, col2...) VALUES.
	var (
		colNameHolder = make([]string, len(cols))
		colValHolder  = make([]string, len(cols))
	)
	for i := range w.cols {
		colNameHolder[i] = fmt.Sprintf(`"%s"`, w.cols[i])

		// This will be filled by the driver.
		if w.backend.opt.DBType == dbTypePostgres {
			// Postgres placeholders are $1, $2 ...
			colValHolder[i] = fmt.Sprintf("$%d", i+1)
		} else {
			colValHolder[i] = "?"
		}
	}

	ins := fmt.Sprintf(`INSERT INTO "%%s" (%s) `, strings.Join(colNameHolder, ","))
	ins += fmt.Sprintf("VALUES (%s)", strings.Join(colValHolder, ","))

	w.backend.schemaMutex.Lock()
	w.backend.resTableSchemas[w.taskName] = w.backend.createTableSchema(cols, colTypes)
	w.backend.schemaMutex.Unlock()

	return nil
}

// IsColTypesRegistered checks whether the column types for a particular taskName's
// structure is registered in the backend.
func (w *SQLDBResultSet) IsColTypesRegistered() bool {
	w.backend.schemaMutex.RLock()
	_, ok := w.backend.resTableSchemas[w.taskName]
	w.backend.schemaMutex.RUnlock()

	return ok
}

// WriteCols writes the column (headers) of a result set to the backend.
// Internally, it creates a sqlDB database and creates a results table
// based on the schema RegisterColTypes() would've created and cached.
// This should only be called once on a ResultWriter instance.
func (w *SQLDBResultSet) WriteCols(cols []string) error {
	if w.colsWritten {
		return fmt.Errorf("columns for '%s' are already written", w.taskName)
	}

	w.backend.schemaMutex.RLock()
	rSchema, ok := w.backend.resTableSchemas[w.taskName]
	w.backend.schemaMutex.RUnlock()

	if !ok {
		return fmt.Errorf("column types for '%s' have not been registered", w.taskName)
	}

	// Create the results table.
	tx, err := w.backend.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(strings.Replace(rSchema.dropTable, "%s", w.backend.quoteIdentifier(w.tbl), 1)); err != nil {
		return err
	}

	if _, err := tx.Exec(strings.Replace(rSchema.createTable, "%s", w.backend.quoteIdentifier(w.tbl), 1)); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

// WriteRow writes an individual row from a result set to the backend.
// Internally, it INSERT()s the given row into the sqlDB results table.
func (w *SQLDBResultSet) WriteRow(row []interface{}) error {
	w.backend.schemaMutex.RLock()
	rSchema, ok := w.backend.resTableSchemas[w.taskName]
	w.backend.schemaMutex.RUnlock()

	if !ok {
		return fmt.Errorf("column types for '%s' have not been registered", w.taskName)
	}

	_, err := w.tx.Exec(strings.Replace(rSchema.insertRow, "%s", w.backend.quoteIdentifier(w.tbl), 1), row...)

	return err
}

// Flush flushes the rows written into the sqlDB pipe.
func (w *SQLDBResultSet) Flush() error {
	err := w.tx.Commit()
	if err != nil {
		return err
	}

	return nil
}

// Close closes the active sqlDB connection.
func (w *SQLDBResultSet) Close() error {
	if w.tx != nil {
		return w.tx.Rollback()
	}

	return nil
}

// createTableSchema takes an SQL query results, gets its column names and types,
// and generates a sqlDB CREATE TABLE() schema for the results.
func (s *SqlDB) createTableSchema(cols []string, colTypes []*sql.ColumnType) insertSchema {
	var (
		colNameHolder = make([]string, len(cols))
		colValHolder  = make([]string, len(cols))
	)

	for i := range cols {
		colNameHolder[i] = s.quoteIdentifier(cols[i])

		// This will be filled by the driver.
		if s.opt.DBType == dbTypePostgres {
			// Postgres placeholders are $1, $2 ...
			colValHolder[i] = fmt.Sprintf("$%d", i+1)
		} else {
			colValHolder[i] = "?"
		}
	}

	var (
		fields   = make([]string, len(cols))
		ranks    = make([]int, len(cols))
		typ      string
		unlogged string
	)

	for i := 0; i < len(cols); i++ {
		typ = colTypes[i].DatabaseTypeName()
		switch typ {
		case "INT2", "INT4", "INT8", "TINYINT", "SMALLINT", "INT", "MEDIUMINT", "BIGINT":
			typ = "BIGINT"
		case "FLOAT4", "FLOAT8", "FLOAT", "DOUBLE":
			typ = "DECIMAL"
		case "DECIMAL", "NUMERIC":
			typ = "DECIMAL"
			// MySQL defaults to DECIMAL(10,0). Preserve valid source precision and scale.
			if s.opt.DBType == dbTypeMysql {
				if prec, scale, ok := colTypes[i].DecimalSize(); ok && prec >= 1 && prec <= 65 && scale >= 0 && scale <= 30 && scale <= prec {
					typ = fmt.Sprintf("DECIMAL(%d,%d)", prec, scale)
				}
			}
		case "TIMESTAMP", "DATETIME":
			typ = "TIMESTAMP"
		case "DATE":
			typ = "DATE"
		case "BOOLEAN":
			typ = "BOOLEAN"
		case "JSON", "JSONB":
			if s.opt.DBType == dbTypePostgres {
				typ = "JSONB"
			} else {
				typ = "JSON"
			}
		case "_INT4", "_INT8", "_TEXT":
			if s.opt.DBType != dbTypePostgres {
				typ = "TEXT"
			}
		default:
			// This includes VARCHAR as drivers don't always report its length.
			typ = "TEXT"
		}

		if nullable, ok := colTypes[i].Nullable(); ok && !nullable {
			typ += " NOT NULL"
		}

		fields[i] = fmt.Sprintf("%s %s", s.quoteIdentifier(cols[i]), typ)
		ranks[i] = columnAlignmentRank(typ)
	}

	// Postgres stores a row as its columns in order, padded so that each column
	// starts on its alignment boundary, so a row of BIGINT, TEXT, BOOLEAN, TEXT
	// wastes more space than one of BIGINT, BOOLEAN, TEXT, TEXT. Order the
	// columns from the widest alignment to the narrowest, with the
	// variable-length types last, to remove that padding (#64). MySQL's row
	// formats don't benefit from it, so its column order is left alone. The
	// INSERT below names its columns, so it does not depend on this order.
	if s.opt.DBType == dbTypePostgres {
		order := make([]int, len(fields))
		for i := range order {
			order[i] = i
		}
		sort.SliceStable(order, func(a, b int) bool { return ranks[order[a]] > ranks[order[b]] })

		ordered := make([]string, len(fields))
		for i, idx := range order {
			ordered[i] = fields[idx]
		}

		fields = ordered
	}

	// If the DB is Postgres, optionally create an "unlogged" table that disables
	// WAL, improving performance of throw-away cache tables.
	// https://www.postgresql.org/docs/current/sql-createtable.html
	if s.opt.DBType == dbTypePostgres && s.opt.UnloggedTables {
		unlogged = "UNLOGGED"
	}

	return insertSchema{
		dropTable:   "DROP TABLE IF EXISTS %s;",
		createTable: fmt.Sprintf("CREATE %s TABLE IF NOT EXISTS %%s (%s);", unlogged, strings.Join(fields, ",")),
		insertRow: fmt.Sprintf("INSERT INTO %%s (%s) VALUES (%s)",
			strings.Join(colNameHolder, ","),
			strings.Join(colValHolder, ",")),
	}
}

// columnAlignmentRank returns the alignment Postgres uses for a column type in
// bytes, or 0 for the variable-length types, which are placed last. Types are
// matched on their base name so a trailing NOT NULL doesn't change the rank.
func columnAlignmentRank(typ string) int {
	base := strings.TrimSuffix(typ, " NOT NULL")

	switch base {
	case "BIGINT", "TIMESTAMP", "TIMESTAMPTZ", "DOUBLE PRECISION":
		return 8
	case "INTEGER", "INT4", "DATE", "REAL":
		return 4
	case "SMALLINT", "INT2":
		return 2
	case "BOOLEAN":
		return 1
	}

	return 0
}

// quoteIdentifier quotes an identifier (table or column name) based on the database type
func (s *SqlDB) quoteIdentifier(name string) string {
	if s.opt.DBType == dbTypePostgres {
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	}

	// MySQL uses backticks
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}
