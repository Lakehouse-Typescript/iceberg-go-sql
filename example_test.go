package icebergsql_test

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergsql "github.com/iceberg-capybara/iceberg-go-sql"
)

func ExampleSession() {
	ctx := context.Background()
	warehouse, err := os.MkdirTemp("", "iceberg-sql-")
	check(err)
	defer func() { check(os.RemoveAll(warehouse)) }()

	catalog, err := hadoop.NewCatalog(ctx, "local", warehouse, nil)
	check(err)
	defer func() { check(catalog.Close()) }()

	sql := icebergsql.NewSession()
	check(sql.AttachCatalog("local", icebergsql.NewIcebergCatalog(catalog)))
	_, err = sql.Exec(ctx, "CREATE NAMESPACE db")
	check(err)
	_, err = sql.Exec(ctx, "CREATE TABLE db.events (id BIGINT, kind STRING) USING ICEBERG")
	check(err)
	_, err = sql.Exec(ctx, "INSERT INTO db.events VALUES (1, 'view'), (2, 'purchase')")
	check(err)

	result, err := sql.Query(ctx, "SELECT id, kind FROM db.events WHERE id >= $1 ORDER BY id", int64(2))
	check(err)
	fmt.Println(result.Rows)
	// Output: [[2 purchase]]
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func ExampleDefaultReadOnlyLimits() {
	limits := icebergsql.DefaultReadOnlyLimits()
	limits.MaxResultRows = 1
	limited, err := icebergsql.NewReadOnlySessionWithLimits(limits)
	check(err)
	ctx := context.Background()
	_, err = limited.Query(ctx, "SELECT 1 UNION ALL SELECT 2")
	var exceeded *icebergsql.LimitError
	if errors.As(err, &exceeded) && exceeded.Field() == icebergsql.MaxResultRowsField {
		fmt.Println(exceeded.Name, exceeded.Limit, exceeded.Actual)
	}

	limits = limited.Limits()
	limits.MaxResultRows = 0
	session, err := icebergsql.NewReadOnlySessionWithLimits(limits)
	check(err)
	result, err := session.Query(ctx, "SELECT 1 UNION ALL SELECT 2")
	check(err)
	fmt.Println(len(result.Rows), session.Limits().MaxScannedRows)
	// Output:
	// result rows 1 2
	// 2 1000000
}

func ExampleLimits_Validate() {
	limits := icebergsql.DefaultReadOnlyLimits()
	limits.MaxScannedRows = -1
	err := limits.Validate()
	var invalid *icebergsql.InvalidLimitError
	if errors.As(err, &invalid) {
		fmt.Println(invalid.Field, invalid.Value)
	}
	// Output: MaxScannedRows -1
}
