// Query only the smoke test event projection, using the repository's DSN driver.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", os.Getenv("SMOKE_DORIS_DSN"))
	if err != nil {
		os.Exit(1)
	}
	defer db.Close()
	query, err := io.ReadAll(os.Stdin)
	if err != nil {
		os.Exit(1)
	}
	rows, err := db.QueryContext(ctx, string(query))
	if err != nil {
		os.Exit(1)
	}
	defer rows.Close()
	data := make([][]string, 0)
	for rows.Next() {
		var row [6]sql.NullString
		if rows.Scan(&row[0], &row[1], &row[2], &row[3], &row[4], &row[5]) != nil {
			os.Exit(1)
		}
		data = append(data, []string{row[0].String, row[1].String, row[2].String, row[3].String, row[4].String, row[5].String})
	}
	if rows.Err() != nil || json.NewEncoder(os.Stdout).Encode(data) != nil {
		os.Exit(1)
	}
}
