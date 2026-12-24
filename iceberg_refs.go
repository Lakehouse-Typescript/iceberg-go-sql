package icebergsql

import (
	"context"
	"errors"

	icebergtable "github.com/apache/iceberg-go/table"
)

func (c *IcebergCatalog) AlterReference(ctx context.Context, name []string, change ReferenceChange) error {
	t, err := c.catalog.LoadTable(ctx, icebergtable.Identifier(name))
	if err != nil {
		return catalogError(err)
	}
	var kind icebergtable.RefType
	switch change.Kind {
	case "branch":
		kind = icebergtable.BranchRef
	case "tag":
		kind = icebergtable.TagRef
	default:
		return failure(InvalidArgument, "unknown reference kind %s", change.Kind)
	}
	if change.Name == "" {
		return failure(InvalidArgument, "reference name is required")
	}
	meta := t.Metadata()
	refs := make(map[string]icebergtable.SnapshotRef)
	for name, ref := range meta.Refs() {
		refs[name] = ref
	}
	existing, exists := refs[change.Name]
	switch change.Action {
	case "create":
		if exists && change.IfExists {
			return nil
		}
		if exists && !change.OrReplace {
			return failure(AlreadyExists, "reference %s already exists", change.Name)
		}
	case "replace", "drop":
		if !exists {
			if change.Action == "drop" && change.IfExists {
				return nil
			}
			return failure(NotFound, "reference %s not found", change.Name)
		}
	default:
		return failure(InvalidArgument, "unknown reference action %s", change.Action)
	}
	if exists && existing.Type != kind {
		return failure(InvalidArgument, "reference %s is a %s", change.Name, existing.Type)
	}
	if change.Name == icebergtable.MainBranch && (change.Action == "drop" || kind != icebergtable.BranchRef) {
		return failure(InvalidOperation, "the main branch cannot be removed or changed to a tag")
	}
	var targetID *int64
	if exists {
		id := existing.SnapshotID
		targetID = &id
	}
	reqs := []icebergtable.Requirement{
		icebergtable.AssertTableUUID(meta.TableUUID()),
		icebergtable.AssertRefSnapshotID(change.Name, targetID),
	}
	var update icebergtable.Update
	if change.Action == "drop" {
		update = icebergtable.NewRemoveSnapshotRefUpdate(change.Name)
	} else {
		var snapshotID int64
		if change.SnapshotID != nil {
			snapshotID = *change.SnapshotID
		} else {
			current := meta.CurrentSnapshot()
			if current == nil {
				return failure(InvalidOperation, "table has no current snapshot")
			}
			snapshotID = current.SnapshotID
			if change.Name != icebergtable.MainBranch {
				id := snapshotID
				reqs = append(reqs, icebergtable.AssertRefSnapshotID(icebergtable.MainBranch, &id))
			}
		}
		if meta.SnapshotByID(snapshotID) == nil {
			return failure(NotFound, "snapshot %d not found", snapshotID)
		}
		var refAge, snapshotAge int64
		var minSnapshots int
		if change.Action == "replace" && exists {
			if existing.MaxRefAgeMs != nil {
				refAge = *existing.MaxRefAgeMs
			}
			if existing.MaxSnapshotAgeMs != nil {
				snapshotAge = *existing.MaxSnapshotAgeMs
			}
			if existing.MinSnapshotsToKeep != nil {
				minSnapshots = *existing.MinSnapshotsToKeep
			}
		}
		if change.MaxRefAgeMillis != nil {
			refAge = *change.MaxRefAgeMillis
		}
		if change.MaxSnapshotAgeMillis != nil {
			snapshotAge = *change.MaxSnapshotAgeMillis
		}
		if change.MinSnapshotsToKeep != nil {
			minSnapshots = *change.MinSnapshotsToKeep
		}
		if refAge < 0 || snapshotAge < 0 || minSnapshots < 0 || kind == icebergtable.TagRef && (snapshotAge != 0 || minSnapshots != 0) {
			return failure(InvalidArgument, "invalid retention settings for %s", change.Kind)
		}
		update = icebergtable.NewSetSnapshotRefUpdate(change.Name, snapshotID, kind, refAge, snapshotAge, minSnapshots)
	}
	_, _, err = c.catalog.CommitTable(ctx, icebergtable.Identifier(name), reqs, []icebergtable.Update{update})
	if errors.Is(err, icebergtable.ErrCommitFailed) {
		return &Error{Code: Conflict, Message: "table reference changed", Cause: err}
	}
	return catalogError(err)
}
