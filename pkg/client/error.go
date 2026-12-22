package client

import (
	"errors"
	"fmt"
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

var (
	// ErrCbtUnavailable reports that a snapshot holds no changed block tracking
	// data to rely on. A backup of it has to read the whole volume.
	ErrCbtUnavailable = errors.New("no changed block tracking data")
	// ErrCbtSessionBusy reports that a snapshot has a CBT session of another
	// caller.
	ErrCbtSessionBusy = errors.New("CBT session busy")
	// ErrCbtSessionLost reports that a CBT session ended during a request.
	ErrCbtSessionLost = errors.New("CBT session lost")
	// ErrOffsetOutOfRange reports a start offset outside a volume.
	ErrOffsetOutOfRange = errors.New("offset out of range")
	// ErrCbtNodeUnavailable reports that none of the nodes that could serve a
	// CBT session for a snapshot is online.
	ErrCbtNodeUnavailable = errors.New("no node online for a CBT session")
)
