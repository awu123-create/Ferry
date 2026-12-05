package migrations_test

import (
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/awu123-create/ferry/migrations"
)

const (
	gooseUpDirective   = "-- +goose Up"
	gooseDownDirective = "-- +goose Down"
)

var migrationFileNameRe = regexp.MustCompile(`^(\d{4})_([a-z0-9_]+)\.sql$`)

// validateMigrationFileNames 校验迁移文件集非空、文件名符合 ^\d{4}_[a-z0-9_]+\.sql$，
// 且四位编号从 0001 起严格连续递增：跳号、重号或从其它数字起步都直接报错。
func validateMigrationFileNames(names []string) error {
	if len(names) == 0 {
		return errors.New("migrations must contain at least one .sql file")
	}
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)

	wantSeq := 1
	for _, name := range sorted {
		m := migrationFileNameRe.FindStringSubmatch(name)
		if m == nil {
			return fmt.Errorf("migration file name %q must match ^\\d{4}_[a-z0-9_]+\\.sql$", name)
		}
		num, err := strconv.Atoi(m[1])
		if err != nil {
			return fmt.Errorf("migration file name %q: parse sequence number: %w", name, err)
		}
		if num != wantSeq {
			return fmt.Errorf("migration %q: sequence number must be %04d (strictly consecutive from 0001, no gaps or duplicates)", name, wantSeq)
		}
		wantSeq++
	}
	return nil
}

// validateMigrationContent 校验单个迁移文件包含先 Up 后 Down 的 Goose 指令，
// 且两段剥离纯注释行与空白后都残留非空 SQL 语句。
func validateMigrationContent(name, content string) error {
	upIdx := strings.Index(content, gooseUpDirective)
	downIdx := strings.Index(content, gooseDownDirective)
	if upIdx < 0 {
		return fmt.Errorf("migration %s: missing %q directive", name, gooseUpDirective)
	}
	if downIdx < 0 {
		return fmt.Errorf("migration %s: missing %q directive", name, gooseDownDirective)
	}
	if upIdx > downIdx {
		return fmt.Errorf("migration %s: %q directive must appear before %q", name, gooseUpDirective, gooseDownDirective)
	}

	upSQL := stripCommentLines(content[upIdx+len(gooseUpDirective) : downIdx])
	if len(upSQL) == 0 {
		return fmt.Errorf("migration %s: Up section contains no SQL statements", name)
	}
	downSQL := stripCommentLines(content[downIdx+len(gooseDownDirective):])
	if len(downSQL) == 0 {
		return fmt.Errorf("migration %s: Down section contains no SQL statements", name)
	}
	return nil
}

// stripCommentLines 剥离纯注释行（含 Goose 指令与 StatementBegin/StatementEnd）与空白行，返回剩余 SQL 行。
func stripCommentLines(section string) []string {
	var out []string
	for _, line := range strings.Split(section, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		out = append(out, trimmed)
	}
	return out
}

// TestMigrations_NumberingAndGooseSections 不依赖外部容器（`go test -short` 直接执行）：
// 校验 migrations.FS 中的迁移文件命名从 0001 起严格连续递增，且每个文件先 Up 后 Down、两段均有非空 SQL。
func TestMigrations_NumberingAndGooseSections(t *testing.T) {
	names, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		t.Fatalf("glob embedded migration files: %v", err)
	}
	if err := validateMigrationFileNames(names); err != nil {
		t.Fatalf("migration file set invalid: %v", err)
	}

	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			content, readErr := fs.ReadFile(migrations.FS, name)
			if readErr != nil {
				t.Fatalf("read embedded migration %s: %v", name, readErr)
			}
			if err := validateMigrationContent(name, string(content)); err != nil {
				t.Fatalf("migration content invalid: %v", err)
			}
		})
	}
}

func TestValidateMigrationFileNames_RejectsEmptyGapsDuplicatesAndBadNames(t *testing.T) {
	cases := []struct {
		name    string
		names   []string
		wantSub string
	}{
		{
			name:    "empty_file_set",
			names:   nil,
			wantSub: "at least one .sql file",
		},
		{
			name:    "skipped_sequence_number_0001_to_0003",
			names:   []string{"0001_init.sql", "0003_add_index.sql"},
			wantSub: "must be 0002",
		},
		{
			name:    "duplicate_sequence_number",
			names:   []string{"0001_init.sql", "0001_init_again.sql", "0002_add_index.sql"},
			wantSub: "must be 0002",
		},
		{
			name:    "not_starting_from_0001",
			names:   []string{"0002_init.sql"},
			wantSub: "must be 0001",
		},
		{
			name:    "name_without_underscore_suffix",
			names:   []string{"0001init.sql"},
			wantSub: "must match",
		},
		{
			name:    "name_with_uppercase_or_dash",
			names:   []string{"0001_Init-File.sql"},
			wantSub: "must match",
		},
		{
			name:    "name_missing_sql_extension",
			names:   []string{"0001_init.txt"},
			wantSub: "must match",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMigrationFileNames(tc.names)
			if err == nil {
				t.Fatalf("expected error for names %v, got nil", tc.names)
			}
			if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got %q", tc.wantSub, err.Error())
			}
		})
	}
}

// TestValidateMigrationFileNames_AcceptsUnsortedInput 验证传入乱序文件名时先排序再校验，不误报跳号。
func TestValidateMigrationFileNames_AcceptsUnsortedInput(t *testing.T) {
	names := []string{"0003_add_outbox.sql", "0001_init.sql", "0002_add_tasks.sql"}
	if err := validateMigrationFileNames(names); err != nil {
		t.Fatalf("expected unsorted but complete sequence to pass, got: %v", err)
	}
}

func TestValidateMigrationContent_RejectsMissingEmptyOrReorderedSections(t *testing.T) {
	cases := []struct {
		name    string
		content string
		wantSub string
	}{
		{
			name:    "missing_down_directive",
			content: "-- +goose Up\nCREATE TABLE t (id INT);\n",
			wantSub: "missing \"-- +goose Down\" directive",
		},
		{
			name:    "missing_up_directive",
			content: "-- +goose Down\nDROP TABLE t;\n",
			wantSub: "missing \"-- +goose Up\" directive",
		},
		{
			name:    "down_before_up",
			content: "-- +goose Down\nDROP TABLE t;\n-- +goose Up\nCREATE TABLE t (id INT);\n",
			wantSub: "must appear before",
		},
		{
			name:    "down_section_only_comments_and_blanks",
			content: "-- +goose Up\nCREATE TABLE t (id INT);\n-- +goose Down\n-- nothing to roll back\n\n",
			wantSub: "Down section contains no SQL statements",
		},
		{
			name:    "up_section_only_comments_and_blanks",
			content: "-- +goose Up\n-- placeholder migration\n\n-- +goose Down\nDROP TABLE t;\n",
			wantSub: "Up section contains no SQL statements",
		},
		{
			name:    "statement_begin_blocks_count_as_sql",
			content: "-- +goose Up\n-- +goose StatementBegin\nCREATE OR REPLACE FUNCTION f() RETURNS trigger AS $$\nBEGIN\n    PERFORM pg_notify('ch', '');\n    RETURN NULL;\nEND;\n$$ LANGUAGE plpgsql;\n-- +goose StatementEnd\n-- +goose Down\n-- +goose StatementBegin\nDROP FUNCTION f();\n-- +goose StatementEnd\n",
		},
		{
			name:    "plain_up_down_roundtrip",
			content: "-- +goose Up\nCREATE INDEX idx ON t (c);\n-- +goose Down\nDROP INDEX idx;\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMigrationContent("0001_probe.sql", tc.content)
			if tc.wantSub == "" {
				if err != nil {
					t.Fatalf("expected valid migration, got error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got %q", tc.wantSub, err.Error())
			}
		})
	}
}
