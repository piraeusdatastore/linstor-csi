package client

import (
	"fmt"
	"strings"
)

type DeleteInProgressError struct {
	Kind      string
	Name      string
	Operation string
}

func (d *DeleteInProgressError) Error() string {
	return fmt.Sprintf("'%s' failed, %s %s is being deleted", d.Operation, d.Kind, d.Name)
}

// ResourceGroupConflictError reports that a resource definition already belongs to a different resource group
// than requested — for a consistency group, a member's StorageClass disagreeing with the group's.
type ResourceGroupConflictError struct {
	Resource string
	Existing string
	Wanted   string
}

func (e *ResourceGroupConflictError) Error() string {
	return fmt.Sprintf("resource definition %q already belongs to resource group %q, but %q was requested", e.Resource, e.Existing, e.Wanted)
}

// CbtUnavailableError reports that a snapshot holds no changed block tracking
// data to rely on. A backup of it has to read the whole volume.
type CbtUnavailableError struct {
	Snapshot string
	Reason   string
}

func (e *CbtUnavailableError) Error() string {
	return fmt.Sprintf("no changed block tracking data for snapshot %q: %s", e.Snapshot, e.Reason)
}

// CbtSessionBusyError reports that another CBT session is open on a snapshot.
type CbtSessionBusyError struct {
	Snapshot string
}

func (e *CbtSessionBusyError) Error() string {
	return fmt.Sprintf("snapshot %q already has a CBT session", e.Snapshot)
}

// OffsetOutOfRangeError reports a start offset outside a volume.
type OffsetOutOfRangeError struct {
	Offset     int64
	VolumeSize int64
}

func (e *OffsetOutOfRangeError) Error() string {
	if e.Offset < 0 {
		return fmt.Sprintf("offset %d is negative", e.Offset)
	}

	return fmt.Sprintf("offset %d is outside the volume of %d bytes", e.Offset, e.VolumeSize)
}

// CbtNodeUnavailableError reports that none of the nodes that could serve a CBT
// session for a snapshot is online.
type CbtNodeUnavailableError struct {
	Snapshot string
	Nodes    []string
}

func (e *CbtNodeUnavailableError) Error() string {
	return fmt.Sprintf("none of the nodes %s that hold snapshot %q with a diskful replica is online", strings.Join(e.Nodes, ", "), e.Snapshot)
}
