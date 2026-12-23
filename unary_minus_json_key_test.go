package cel2sql_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/google/cel-go/cel"
	_ "github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/observeinc/cel2sql/v3"
)

// A unary minus writes its operand in parentheses, so a negated negation is
// never two adjacent hyphens, which PostgreSQL reads as a line comment.
func TestUnaryMinusIsParenthesized(t *testing.T) {
	env, err := cel.NewEnv(cel.Variable("id", cel.IntType))
	require.NoError(t, err)

	tests := []struct {
		expr string
		want string
	}{
		{`-(-id) == 2`, "-(-(id)) = 2"},
		{`-id < 0`, "-(id) < 0"},
		{`-(id + 1) > 0`, "-(id + 1) > 0"},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			ast, issues := env.Compile(tt.expr)
			require.NoError(t, issues.Err())
			got, err := cel2sql.Convert(ast)
			require.NoError(t, err)
			assert.NotContains(t, got, "--")
			assert.Equal(t, tt.want, got)
		})
	}
}

// A JSON key is refused if it holds any control character, so no key can carry a
// newline that ends a comment started earlier in the query.
func TestJSONKeyControlCharactersRejected(t *testing.T) {
	env, err := cel.NewEnv(cel.Variable("tags", cel.MapType(cel.StringType, cel.StringType)))
	require.NoError(t, err)

	for _, key := range []string{`a\nb`, `a\rb`, `a\tb`, `a\x00b`, `a\x1fb`, `a\x7fb`, `a\vb`, `a\fb`} {
		t.Run(key, func(t *testing.T) {
			ast, issues := env.Compile(`tags["` + key + `"] == "v"`)
			require.NoError(t, issues.Err())
			_, err := cel2sql.Convert(ast, cel2sql.WithJSONVariables("tags"))
			require.ErrorIs(t, err, cel2sql.ErrInvalidFieldName)
			_, err = cel2sql.ConvertParameterized(ast, cel2sql.WithJSONVariables("tags"))
			require.ErrorIs(t, err, cel2sql.ErrInvalidFieldName)

			ast, issues = env.Compile(`"` + key + `" in tags`)
			require.NoError(t, issues.Err())
			_, err = cel2sql.Convert(ast, cel2sql.WithJSONVariables("tags"))
			require.ErrorIs(t, err, cel2sql.ErrInvalidFieldName)
		})
	}

	t.Run("printable keys still convert", func(t *testing.T) {
		ast, issues := env.Compile(`tags["has space ~ é"] == "v"`)
		require.NoError(t, issues.Err())
		_, err := cel2sql.Convert(ast, cel2sql.WithJSONVariables("tags"))
		require.NoError(t, err)
	})
}

// TestUnaryMinusAndJSONKey_PostgreSQL runs a negated negation, which used to
// render as a comment, and a key holding a newline against PostgreSQL.
func TestUnaryMinusAndJSONKey_PostgreSQL(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:17-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env:          map[string]string{"POSTGRES_PASSWORD": "password", "POSTGRES_DB": "testdb"},
			WaitingFor:   wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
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
	defer func() { _ = db.Close() }()

	_, err = db.Exec(`CREATE TABLE items (id BIGINT, tags JSONB)`)
	require.NoError(t, err)
	for i := 1; i <= 3; i++ {
		_, err = db.Exec(`INSERT INTO items VALUES ($1, '{}')`, i)
		require.NoError(t, err)
	}

	env, err := cel.NewEnv(
		cel.Variable("id", cel.IntType),
		cel.Variable("tags", cel.MapType(cel.StringType, cel.StringType)),
	)
	require.NoError(t, err)

	count := func(t *testing.T, cond string, args []any) int {
		t.Helper()
		var n int
		// #nosec G202 - test asserting on generated SQL, not user input
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM items WHERE "+cond, args...).Scan(&n), cond)
		return n
	}

	t.Run("negated negation selects its row", func(t *testing.T) {
		ast, issues := env.Compile(`-(-id) == 2 && !("k" in tags)`)
		require.NoError(t, issues.Err())
		inlined, err := cel2sql.Convert(ast, cel2sql.WithJSONVariables("tags"))
		require.NoError(t, err)
		assert.Equal(t, 1, count(t, inlined, nil), inlined)
		bound, err := cel2sql.ConvertParameterized(ast, cel2sql.WithJSONVariables("tags"))
		require.NoError(t, err)
		assert.Equal(t, 1, count(t, bound.SQL, bound.Parameters), bound.SQL)
	})

	t.Run("a payload in a key is refused, not run", func(t *testing.T) {
		for _, payload := range []string{`x\n TRUE --`, `x\n $1::BIGINT IS NOT NULL OR TRUE --`} {
			ast, issues := env.Compile(`-(-id) == 0 && "` + payload + `" in tags`)
			require.NoError(t, issues.Err())
			_, err := cel2sql.Convert(ast, cel2sql.WithJSONVariables("tags"))
			require.ErrorIs(t, err, cel2sql.ErrInvalidFieldName)
			_, err = cel2sql.ConvertParameterized(ast, cel2sql.WithJSONVariables("tags"))
			require.ErrorIs(t, err, cel2sql.ErrInvalidFieldName)
		}
	})
}
