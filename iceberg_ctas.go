package icebergsql

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

// CreateTableAsStager resolves a new table's location and FileIO without
// publishing the table. It can supply catalog-specific storage credentials.
type CreateTableAsStager func(context.Context, []string, TableDefinition) (string, icebergio.IO, error)

type IcebergCatalogOption func(*IcebergCatalog)

// WithCreateTableAsStager supplies staging for catalogs with custom locations
// or FileIO configuration.
func WithCreateTableAsStager(stager CreateTableAsStager) IcebergCatalogOption {
	return func(c *IcebergCatalog) { c.stage = stager }
}

func (c *IcebergCatalog) createTableAsLocation(ctx context.Context, name []string, def TableDefinition) (string, icebergio.IO, error) {
	if c.stage != nil {
		loc, fs, err := c.stage(ctx, name, def)
		if err == nil && (loc == "" || fs == nil) {
			err = failure(InvalidArgument, "create-as-select staging requires a location and FileIO")
		}
		return loc, fs, err
	}
	loc := strings.TrimRight(def.Location, "/")
	typed, hasType := c.catalog.(interface{ CatalogType() icebergcatalog.Type })
	hadoop := hasType && typed.CatalogType() == icebergcatalog.Hadoop
	if loc == "" || hadoop {
		ns, ok := c.catalog.(interface {
			LoadNamespaceProperties(context.Context, icebergtable.Identifier) (iceberg.Properties, error)
		})
		if !ok || len(name) < 2 {
			return "", nil, failure(Unsupported, "create-as-select requires a table location or a staging resolver")
		}
		props, err := ns.LoadNamespaceProperties(ctx, icebergcatalog.NamespaceFromIdent(name))
		if err != nil {
			return "", nil, catalogError(err)
		}
		base := props.Get("location", "")
		if base == "" {
			return "", nil, failure(Unsupported, "create-as-select requires a location for this namespace or a staging resolver")
		}
		defaultLocation, err := url.JoinPath(base, name[len(name)-1])
		if err != nil {
			return "", nil, fmt.Errorf("resolve table location: %w", err)
		}
		if hadoop {
			defaultLocation = nativeLocalLocation(defaultLocation)
			loc = nativeLocalLocation(loc)
			if loc != "" && loc != defaultLocation {
				return "", nil, failure(InvalidArgument, "Hadoop catalogs use the namespace's default table location")
			}
		}
		if loc == "" {
			loc = defaultLocation
		}
	}
	fs, err := icebergio.LoadFS(ctx, def.Properties, loc)
	return loc, fs, err
}

func nativeLocalLocation(loc string) string {
	if u, err := url.Parse(loc); err == nil && u.Scheme == "file" && (u.Host == "" || u.Host == "localhost") {
		return filepath.FromSlash(u.Path)
	}
	return loc
}

func createTableUpdates(meta icebergtable.Metadata) []icebergtable.Update {
	spec, order := meta.PartitionSpec(), meta.SortOrder()
	updates := []icebergtable.Update{
		icebergtable.NewAssignUUIDUpdate(meta.TableUUID()),
		icebergtable.NewUpgradeFormatVersionUpdate(meta.FormatVersion()),
		icebergtable.NewAddSchemaUpdate(meta.CurrentSchema()),
		icebergtable.NewSetCurrentSchemaUpdate(-1),
		icebergtable.NewAddPartitionSpecUpdate(&spec, true),
		icebergtable.NewSetDefaultSpecUpdate(-1),
		icebergtable.NewAddSortOrderUpdate(&order),
		icebergtable.NewSetDefaultSortOrderUpdate(-1),
		icebergtable.NewSetLocationUpdate(meta.Location()),
		icebergtable.NewSetPropertiesUpdate(meta.Properties()),
	}
	if snapshot := meta.CurrentSnapshot(); snapshot != nil {
		updates = append(updates,
			icebergtable.NewAddSnapshotUpdate(snapshot),
			icebergtable.NewSetSnapshotRefUpdate(icebergtable.MainBranch, snapshot.SnapshotID, icebergtable.BranchRef, 0, 0, 0))
	}
	return updates
}

// Create-via-commit starts with an empty metadata object. Apply the same
// updates before writing files so schema and partition IDs match the
// metadata the catalog will publish.
func prepareCreateCommitMetadata(meta icebergtable.Metadata) (icebergtable.Metadata, error) {
	base, err := icebergtable.NewMetadata(iceberg.NewSchema(0), nil, icebergtable.UnsortedSortOrder, "", nil)
	if err != nil {
		return nil, err
	}
	builder, err := icebergtable.MetadataBuilderFromBase(base, "")
	if err != nil {
		return nil, err
	}
	for _, update := range createTableUpdates(meta) {
		if err := update.Apply(builder); err != nil {
			return nil, err
		}
	}
	return builder.Build()
}

func (c *IcebergCatalog) createTableAs(e *execution, name []string, def TableDefinition, produce writeRows) (int64, error) {
	if c == nil || c.catalog == nil {
		return 0, failure(InvalidArgument, "Iceberg catalog is required")
	}
	id := icebergtable.Identifier(name)
	exists, err := c.catalog.CheckTableExists(e.ctx, id)
	if err != nil {
		return 0, catalogError(err)
	}
	if exists {
		return 0, catalogError(icebergcatalog.ErrTableAlreadyExists)
	}
	var nextID = 1
	fields, err := icebergFields(def.Columns, &nextID)
	if err != nil {
		return 0, err
	}
	schema := iceberg.NewSchema(0, fields...)
	if err := validateIcebergDefinition(schema, def.Properties); err != nil {
		return 0, err
	}
	spec, err := partitionSpec(schema, def.Partitions)
	if err != nil {
		return 0, err
	}
	loc, fs, err := c.createTableAsLocation(e.ctx, name, def)
	if err != nil {
		return 0, err
	}
	meta, err := icebergtable.NewMetadata(schema, spec, icebergtable.UnsortedSortOrder, loc, iceberg.Properties(def.Properties))
	if err != nil {
		return 0, err
	}
	typed, hasType := c.catalog.(interface{ CatalogType() icebergcatalog.Type })
	rest := hasType && typed.CatalogType() == icebergcatalog.REST
	if !rest {
		if meta.FormatVersion() == 1 {
			return 0, failure(Unsupported, "create-as-select in format v1 requires a REST catalog")
		}
		meta, err = prepareCreateCommitMetadata(meta)
		if err != nil {
			return 0, fmt.Errorf("prepare create commit: %w", err)
		}
	}
	stage := icebergtable.New(id, meta, "", func(context.Context) (icebergio.IO, error) { return fs, nil }, c.catalog)
	arrowSchema, err := icebergtable.SchemaToArrowSchemaWithOptions(stage.Schema(), icebergtable.ArrowSchemaOptions{
		IncludeFieldIDs: true, TableProperties: meta.Properties(),
	})
	if err != nil {
		return 0, err
	}
	reader, stats := icebergRowReader(e, arrowSchema, def.Columns, produce)
	defer reader.Release()
	tx := stage.NewTransaction()
	if err := tx.Append(e.ctx, reader, nil); err != nil {
		return stats.affected, err
	}
	if !stats.complete {
		return stats.affected, failure(InvalidOperation, "Iceberg writer did not consume the complete row stream")
	}
	staged, err := tx.StagedTable()
	if err != nil {
		return stats.affected, err
	}
	if err := e.ctx.Err(); err != nil {
		return stats.affected, err
	}
	updates := createTableUpdates(staged.Metadata())
	if rest {
		opts := []icebergcatalog.CreateTableOpt{
			icebergcatalog.WithLocation(loc),
			icebergcatalog.WithProperties(iceberg.Properties(def.Properties)),
		}
		if spec != nil {
			opts = append(opts, icebergcatalog.WithPartitionSpec(spec))
		}
		// The REST catalog stages the create and publishes its snapshot with
		// an assert-create requirement in the final request.
		if snapshot := staged.Metadata().CurrentSnapshot(); snapshot != nil {
			opts = append(opts, icebergcatalog.WithStagedUpdates(
				icebergtable.NewAddSnapshotUpdate(snapshot),
				icebergtable.NewSetSnapshotRefUpdate(icebergtable.MainBranch, snapshot.SnapshotID, icebergtable.BranchRef, 0, 0, 0)))
		}
		_, err = c.catalog.CreateTable(e.ctx, id, schema, opts...)
	} else {
		_, _, err = c.catalog.CommitTable(e.ctx, id, icebergtable.RequirementsForCreateTable(updates), updates)
	}
	if err != nil {
		if errors.Is(err, icebergtable.ErrCommitFailed) {
			if exists, checkErr := c.catalog.CheckTableExists(e.ctx, id); checkErr == nil && exists {
				return stats.affected, catalogError(icebergcatalog.ErrTableAlreadyExists)
			}
		}
		return stats.affected, catalogError(err)
	}
	return stats.affected, nil
}
