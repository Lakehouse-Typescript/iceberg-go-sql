package icebergsql

import (
	"context"
	"errors"
	"strings"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	icebergview "github.com/apache/iceberg-go/view"
)

func icebergCapability[T any](c icebergcatalog.TableCatalog) (T, bool) {
	if capability, ok := any(c).(T); ok {
		return capability, true
	}
	if catalog, ok := c.(icebergcatalog.Catalog); ok {
		return icebergcatalog.As[T](catalog)
	}
	var zero T
	return zero, false
}

func icebergSQLView(v *icebergview.View) (*View, error) {
	if v == nil || v.CurrentVersion() == nil || v.CurrentSchema() == nil {
		return nil, failure(InvalidOperation, "view metadata is incomplete")
	}
	version := v.CurrentVersion()
	for _, representation := range version.Representations {
		if representation.Type != "sql" || !strings.EqualFold(representation.Dialect, "spark") {
			continue
		}
		if err := validateSpatialProperties(v.CurrentSchema(), v.Properties()); err != nil {
			return nil, err
		}
		cols, err := icebergColumns(v.CurrentSchema())
		if err != nil {
			return nil, err
		}
		return NewView(ViewDefinition{
			SQL: representation.SQL, Columns: cols,
			DefaultCatalog: version.DefaultCatalog, DefaultNamespace: version.DefaultNamespace, Properties: v.Properties(),
		})
	}
	return nil, failure(Unsupported, "view has no Spark SQL representation")
}

func icebergViewDefinition(def ViewDefinition) (*icebergview.Version, *iceberg.Schema, error) {
	id := 1
	fields, err := icebergFields(def.Columns, &id)
	if err != nil {
		return nil, nil, err
	}
	schema := iceberg.NewSchema(0, fields...)
	version, err := icebergview.NewVersionFromSQL(1, schema.ID, icebergview.Representation{
		SQL: def.SQL, Dialect: "spark",
	}, def.DefaultNamespace, icebergview.WithDefaultViewCatalog(def.DefaultCatalog))
	return version, schema, err
}

func (c *IcebergCatalog) CreateView(ctx context.Context, name []string, def ViewDefinition) error {
	views, ok := icebergCapability[icebergcatalog.ViewCatalog](c.catalog)
	if !ok {
		return failure(Unsupported, "Iceberg catalog does not support views")
	}
	version, schema, err := icebergViewDefinition(def)
	if err != nil {
		return err
	}
	var opts []icebergcatalog.CreateViewOpt
	if len(def.Properties) > 0 {
		opts = append(opts, icebergcatalog.WithViewProperties(iceberg.Properties(def.Properties)))
	}
	_, err = views.CreateView(ctx, icebergtable.Identifier(name), version, schema, opts...)
	return catalogError(err)
}

func (c *IcebergCatalog) ReplaceView(ctx context.Context, name []string, def ViewDefinition) error {
	views, ok := icebergCapability[icebergcatalog.ViewCatalog](c.catalog)
	if !ok {
		return failure(Unsupported, "Iceberg catalog does not support views")
	}
	current, err := views.LoadView(ctx, icebergtable.Identifier(name))
	if err != nil {
		return catalogError(err)
	}
	updates, ok := icebergCapability[icebergcatalog.UpdatableViewCatalog](c.catalog)
	if !ok {
		return failure(Unsupported, "Iceberg catalog cannot update views")
	}
	version, schema, err := icebergViewDefinition(def)
	if err != nil {
		return err
	}
	builder, err := icebergview.MetadataBuilderFromBase(current.Metadata())
	if err != nil {
		return err
	}
	builder.SetCurrentVersion(version, schema)
	if len(def.Properties) > 0 {
		builder.SetProperties(iceberg.Properties(def.Properties))
	}
	built, err := builder.Build()
	if err != nil {
		return err
	}
	_, err = updates.UpdateView(ctx, icebergtable.Identifier(name),
		[]icebergview.Requirement{icebergview.AssertViewUUID(current.Metadata().ViewUUID())}, built.Changes)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return &Error{Code: Conflict, Message: "view changed since the statement began", Cause: err}
	}
	return catalogError(err)
}

func (c *IcebergCatalog) DropView(ctx context.Context, name []string) error {
	views, ok := icebergCapability[icebergcatalog.ViewCatalog](c.catalog)
	if !ok {
		return failure(Unsupported, "Iceberg catalog does not support views")
	}
	return catalogError(views.DropView(ctx, icebergtable.Identifier(name)))
}

func (c *IcebergCatalog) AlterViewProperties(ctx context.Context, name []string, props map[string]string, removals []string, ifExists bool) error {
	views, ok := icebergCapability[icebergcatalog.ViewCatalog](c.catalog)
	if !ok {
		return failure(Unsupported, "Iceberg catalog does not support views")
	}
	current, err := views.LoadView(ctx, icebergtable.Identifier(name))
	if err != nil {
		return catalogError(err)
	}
	if !ifExists {
		for _, key := range removals {
			if _, ok := current.Properties()[key]; !ok {
				return failure(InvalidArgument, "view property %s does not exist", key)
			}
		}
	}
	updates, ok := icebergCapability[icebergcatalog.UpdatableViewCatalog](c.catalog)
	if !ok {
		return failure(Unsupported, "Iceberg catalog cannot update views")
	}
	builder, err := icebergview.MetadataBuilderFromBase(current.Metadata())
	if err != nil {
		return err
	}
	if len(props) > 0 {
		builder.SetProperties(iceberg.Properties(props))
	}
	if len(removals) > 0 {
		builder.RemoveProperties(removals)
	}
	built, err := builder.Build()
	if err != nil {
		return err
	}
	_, err = updates.UpdateView(ctx, icebergtable.Identifier(name),
		[]icebergview.Requirement{icebergview.AssertViewUUID(current.Metadata().ViewUUID())}, built.Changes)
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return &Error{Code: Conflict, Message: "view changed since the statement began", Cause: err}
	}
	return catalogError(err)
}
