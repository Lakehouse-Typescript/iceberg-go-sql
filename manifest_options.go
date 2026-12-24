package icebergsql

import (
	"strings"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

func manifestRewriteOptions(t *icebergtable.Table, args map[string]any) ([]icebergtable.RewriteManifestsOpt, error) {
	specID := t.Metadata().DefaultPartitionSpec()
	if args["spec_id"] != nil {
		id, err := procedureLong(args, "spec_id")
		if err != nil || id < 0 || int64(int(id)) != id {
			return nil, failure(InvalidArgument, "invalid spec_id")
		}
		specID = int(id)
	}
	opts := []icebergtable.RewriteManifestsOpt{icebergtable.WithRewriteSpecID(specID)}
	if args["sort_by"] == nil {
		return opts, nil
	}
	names, ok := args["sort_by"].([]any)
	if !ok {
		return nil, failure(InvalidArgument, "sort_by must be an array of partition field names")
	}
	var spec *iceberg.PartitionSpec
	for _, candidate := range t.Metadata().PartitionSpecs() {
		if candidate.ID() == specID {
			spec = &candidate
			break
		}
	}
	if spec == nil {
		return nil, failure(InvalidArgument, "unknown partition spec %d", specID)
	}
	fields := make(map[string]int, spec.NumFields())
	for _, field := range spec.Fields() {
		fields[strings.ToLower(field.Name)] = field.FieldID
	}
	ids := make([]int, 0, len(names))
	seen := make(map[int]bool, len(names))
	for _, value := range names {
		name, ok := value.(string)
		if !ok || name == "" {
			return nil, failure(InvalidArgument, "sort_by must contain partition field names")
		}
		id, ok := fields[strings.ToLower(name)]
		if !ok {
			return nil, failure(InvalidArgument, "partition field %s not found in spec %d", name, specID)
		}
		if seen[id] {
			return nil, failure(InvalidArgument, "duplicate partition field %s", name)
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		for _, field := range spec.Fields() {
			ids = append(ids, field.FieldID)
		}
	}
	if len(ids) > 0 {
		opts = append(opts, icebergtable.WithRewriteManifestClusterBy(func(file iceberg.DataFile) any {
			partition := file.Partition()
			values := make([]any, len(ids))
			for i, id := range ids {
				values[i] = partition[id]
			}
			return valueKey(values)
		}))
	}
	return opts, nil
}
