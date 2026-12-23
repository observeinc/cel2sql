package cel2sql_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/ext"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/observeinc/cel2sql/v3"
)

// boundLiteralRow is one seeded row. The names hold the LIKE wildcards, the LIKE
// escape, a quote and mixed case, so a pattern that is not escaped or bound
// correctly matches a row it should not.
type boundLiteralRow struct {
	id    int64
	name  string
	ratio float64
}

var boundLiteralRows = []boundLiteralRow{
	{1, "abc", 0.5},
	{2, "50% off", 1.5},
	{3, "a_b", 2.5},
	{4, "axb", 3.5},
	{5, `back\slash`, 4.5},
	{6, "it's", 5.5},
	{7, "ABC", 6.5},
	{8, "100%", 7.5},
}

// boundLiteralExprs are the expressions whose literals ConvertParameterized binds
// with a type or binds where it used to inline them. Each one returns a bool, an
// int or a double, and is compared with cel-go row by row.
var boundLiteralExprs = []string{
	// A numeric literal in a CASE branch, which PostgreSQL resolves as text when
	// it is bare.
	`(name == "abc" ? 10 : 2) > 3`,
	`(name.contains("a") ? 10 : 0) + (name.startsWith("a") ? 5 : 0)`,
	`-((name.contains("b") ? 1000 : 0) + (name.endsWith("c") ? 50 : 0))`,
	`name == "abc" ? 1.5 : 0.25`,
	`(ratio > 2.0 ? 1 : 0) + id`,
	// Comprehensions over a list literal build ARRAY[...], text when bare.
	`[1, 3, 5].exists(i, i == id)`,
	`(([2, 4].exists(i, i == id)) ? 50 : 0) + 1`,
	`[0.5, 7.5].exists(r, r == ratio)`,
	// A uint within int64 is bound as BIGINT, a larger one as NUMERIC text.
	`uint(id) == 3u`,
	`uint(id) < 18446744073709551615u`,
	// A computed index or length reaches a function that takes integer.
	`name.substring(name.lastIndexOf("/") + 1)`,
	`name.substring(size(name) - 3)`,
	`name.substring(1, size(name) - 1)`,
	`name.charAt(size(name) - 1)`,
	`name.charAt(size(name) - 1) == "c"`,
	`name.indexOf("b", size(name) - 2)`,
	`name.substring(size(name) - 2, size(name))`,
	// LIKE patterns: wildcards, the escape character and a quote are literal.
	`name.startsWith("50%")`,
	`name.startsWith("a_")`,
	`name.startsWith("back\\")`,
	`name.startsWith("it's")`,
	`name.endsWith("%")`,
	`name.endsWith("_b")`,
	`name.startsWith("' OR 1=1 --")`,
	`name.startsWith("\\' OR TRUE OR '")`,
	// Regex patterns.
	`name.matches("^it's")`,
	`name.matches("(?i)^a")`,
	`name.matches("\\\\")`,
	`name.matches("^[0-9]+%")`,
	`name.matches("\\' OR TRUE OR '")`,
}

func TestBoundLiterals_PostgreSQL(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:17-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_PASSWORD": "password",
				"POSTGRES_DB":       "testdb",
			},
			WaitingFor: wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
		},
		Started: true,
	})
	require.NoError(t, err)
	defer func() {
		if termErr := container.Terminate(ctx); termErr != nil {
			t.Logf("failed to terminate container: %v", termErr)
		}
	}()

	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.MappedPort(ctx, "5432")
	require.NoError(t, err)

	db, err := sql.Open("postgres",
		"host="+host+" port="+port.Port()+" user=postgres password=password dbname=testdb sslmode=disable")
	require.NoError(t, err)
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			t.Logf("failed to close db: %v", closeErr)
		}
	}()
	// One connection, so the SET below governs every query that follows it.
	db.SetMaxOpenConns(1)

	_, err = db.Exec(`CREATE TABLE items (id BIGINT, name TEXT, ratio DOUBLE PRECISION)`)
	require.NoError(t, err)
	for _, r := range boundLiteralRows {
		_, err = db.Exec(`INSERT INTO items VALUES ($1, $2, $3)`, r.id, r.name, r.ratio)
		require.NoError(t, err)
	}

	env, err := cel.NewEnv(
		ext.Strings(),
		cel.Variable("id", cel.IntType),
		cel.Variable("name", cel.StringType),
		cel.Variable("ratio", cel.DoubleType),
	)
	require.NoError(t, err)

	// A bound literal does not depend on how the server reads backslashes.
	for _, setting := range []string{"on", "off"} {
		t.Run("standard_conforming_strings="+setting, func(t *testing.T) {
			_, err := db.Exec("SET standard_conforming_strings = " + setting)
			require.NoError(t, err)
			for _, expr := range boundLiteralExprs {
				t.Run(expr, func(t *testing.T) {
					ast, issues := env.Compile(expr)
					require.NoError(t, issues.Err())
					prg, err := env.Program(ast)
					require.NoError(t, err)

					result, err := cel2sql.ConvertParameterized(ast)
					require.NoError(t, err)

					// #nosec G202 - test asserting on generated SQL, not user input
					query := "SELECT id, (" + result.SQL + ")::text FROM items ORDER BY id"
					rows, err := db.Query(query, result.Parameters...)
					require.NoError(t, err, "SQL must execute: %s %v", query, result.Parameters)
					got := map[int64]string{}
					for rows.Next() {
						var id int64
						var v sql.NullString
						require.NoError(t, rows.Scan(&id, &v))
						got[id] = v.String
					}
					require.NoError(t, rows.Err())
					require.NoError(t, rows.Close())

					for _, r := range boundLiteralRows {
						out, _, err := prg.Eval(map[string]any{"id": r.id, "name": r.name, "ratio": r.ratio})
						require.NoError(t, err)
						assert.Equal(t, celAsSQLText(out), got[r.id], "row %d %q\nSQL: %s %v", r.id, r.name, result.SQL, result.Parameters)
					}
				})
			}
		})
	}
}

// celAsSQLText renders a cel-go result the way PostgreSQL casts the matching SQL
// value to text.
func celAsSQLText(v ref.Val) string {
	switch x := v.Value().(type) {
	case bool:
		if x {
			return "true"
		}
		return "false"
	case float64:
		return fmt.Sprintf("%g", x)
	default:
		return fmt.Sprint(x)
	}
}
