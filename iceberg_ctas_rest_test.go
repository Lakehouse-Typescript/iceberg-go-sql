package icebergsql

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergtable "github.com/apache/iceberg-go/table"
)

func TestCreateAsWithRestCatalog(t *testing.T) {
	for _, version := range []string{"1", "2", "3"} {
		t.Run("v"+version, func(t *testing.T) { testCreateAsWithRestCatalog(t, version) })
	}
}

func testCreateAsWithRestCatalog(t *testing.T, version string) {
	ctx := context.Background()
	location := t.TempDir()
	var mu sync.Mutex
	var metadata icebergtable.Metadata
	var published bool
	var calls []string
	respond := func(w http.ResponseWriter, v any) {
		t.Helper()
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(v); err != nil {
			t.Errorf("write response: %v", err)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fail := func(err error) {
			t.Errorf("REST request %s %s: %v", r.Method, r.URL.Path, err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		response := func() {
			respond(w, map[string]any{"metadata": metadata, "metadata-location": filepath.Join(location, "metadata", "v1.metadata.json")})
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/config":
			respond(w, map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/namespaces/db":
			respond(w, map[string]any{"namespace": []string{"db"}, "properties": map[string]string{"location": filepath.Dir(location)}})
		case (r.Method == http.MethodHead || r.Method == http.MethodGet) && r.URL.Path == "/v1/namespaces/db/tables/created":
			if !published {
				http.NotFound(w, r)
			} else if r.Method == http.MethodGet {
				response()
			}
		case r.Method == http.MethodPost && r.URL.Path == "/v1/namespaces/db/tables":
			var req struct {
				Schema     *iceberg.Schema        `json:"schema"`
				Spec       *iceberg.PartitionSpec `json:"partition-spec"`
				Location   string                 `json:"location"`
				Properties iceberg.Properties     `json:"properties"`
				Staged     bool                   `json:"stage-create"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				fail(err)
				return
			}
			if !req.Staged || req.Schema == nil {
				fail(fmt.Errorf("expected staged create with schema"))
				return
			}
			calls = append(calls, "stage")
			var err error
			metadata, err = icebergtable.NewMetadata(req.Schema, req.Spec, icebergtable.UnsortedSortOrder, req.Location, req.Properties)
			if err != nil {
				fail(err)
				return
			}
			response()
		case r.Method == http.MethodPost && r.URL.Path == "/v1/namespaces/db/tables/created":
			var req struct {
				Requirements []struct {
					Type string `json:"type"`
				} `json:"requirements"`
				Updates icebergtable.Updates `json:"updates"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				fail(err)
				return
			}
			if metadata == nil || len(req.Requirements) != 1 || req.Requirements[0].Type != "assert-create" {
				fail(fmt.Errorf("expected assert-create after staging"))
				return
			}
			builder, err := icebergtable.MetadataBuilderFromBase(metadata, "")
			if err != nil {
				fail(err)
				return
			}
			for _, update := range req.Updates {
				if err := update.Apply(builder); err != nil {
					fail(err)
					return
				}
			}
			metadata, err = builder.Build()
			if err != nil {
				fail(err)
				return
			}
			calls = append(calls, "commit")
			published = true
			response()
		default:
			fail(fmt.Errorf("unexpected endpoint"))
		}
	}))
	defer server.Close()
	cat, err := rest.NewCatalog(ctx, "rest", server.URL, rest.WithOAuthToken("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestResource(t, cat)
	s := NewSession()
	if err := s.AttachCatalog("rest", NewIcebergCatalog(cat), "db"); err != nil {
		t.Fatal(err)
	}
	sql := fmt.Sprintf("CREATE TABLE created LOCATION '%s' PARTITIONED BY (bucket(4, id)) TBLPROPERTIES ('format-version'='%s') AS SELECT 1 AS id UNION ALL SELECT 2", location, version)
	result, err := s.Exec(ctx, sql)
	if err != nil || result.RowsAffected != 2 {
		t.Fatalf("create: %#v, %v", result, err)
	}
	mu.Lock()
	gotCalls := append([]string(nil), calls...)
	mu.Unlock()
	if !reflect.DeepEqual(gotCalls, []string{"stage", "commit"}) {
		t.Fatalf("publication calls: %v", gotCalls)
	}
	rows, err := s.Query(ctx, "SELECT id FROM created ORDER BY id")
	if err != nil || !reflect.DeepEqual(rows.Rows, []Row{{int64(1)}, {int64(2)}}) {
		t.Fatalf("read created table: %#v, %v", rows, err)
	}
}
