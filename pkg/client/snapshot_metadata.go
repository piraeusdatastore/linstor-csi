package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	lapiconsts "github.com/LINBIT/golinstor"
	lapi "github.com/LINBIT/golinstor/client"

	"github.com/piraeusdatastore/linstor-csi/pkg/linstor"
	"github.com/piraeusdatastore/linstor-csi/pkg/linstor/util"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

const (
	// cbtPageSize is the number of extents requested per page. It does not
	// depend on the max_results of a SnapshotMetadata request, which the driver
	// applies when it splits the ranges into responses.
	cbtPageSize = 10000
	// cbtStartTimeout bounds starting a CBT session, which copies a thick
	// snapshot. It is the sidecar's default limit for a whole request.
	cbtStartTimeout = 10 * time.Minute
	// cbtFinishTimeout bounds closing a CBT session, which also runs after the
	// request was cancelled.
	cbtFinishTimeout = 2 * time.Minute
)

// SnapAllocated calls send with the ranges of a CBT snapshot that may hold
// data, from startOffset on, one LINSTOR page at a time.
func (s *Linstor) SnapAllocated(ctx context.Context, snap *volume.SnapshotId, startOffset int64, send func(volumeSize int64, ranges []volume.BlockRange) error) error {
	return s.snapRanges(ctx, snap, lapi.CbtExtentsModeZero, "", startOffset, send)
}

// SnapDelta calls send with the ranges of the CBT snapshot target that changed
// since base, from startOffset on, one LINSTOR page at a time. base must be the
// CBT snapshot taken right before target; it may already be deleted.
func (s *Linstor) SnapDelta(ctx context.Context, base, target *volume.SnapshotId, startOffset int64, send func(volumeSize int64, ranges []volume.BlockRange) error) error {
	for _, snap := range []*volume.SnapshotId{base, target} {
		if snap.Type != volume.SnapshotTypeInCluster {
			return &CbtUnavailableError{Snapshot: snap.String(), Reason: "only in-cluster snapshots track changed blocks"}
		}
	}

	baseCbtID, err := s.cbtBase(ctx, base, target)
	if err != nil {
		return err
	}

	return s.snapRanges(ctx, target, lapi.CbtExtentsModeDirty, baseCbtID, startOffset, send)
}

// cbtBase returns the CBT id of base if it is the recorded CBT base of target,
// see linstor.PropertyCbtBasePrefix.
func (s *Linstor) cbtBase(ctx context.Context, base, target *volume.SnapshotId) (string, error) {
	rd, err := s.client.ResourceDefinitions.Get(ctx, target.SourceName)
	if err != nil {
		return "", fmt.Errorf("failed to get resource definition of snapshot %s: %w", target, err)
	}

	record := rd.Props[linstor.PropertyCbtBasePrefix+target.SnapshotName]
	if record == "" {
		// The record goes away with its snapshot.
		if _, err := s.client.Resources.GetSnapshot(ctx, target.SourceName, target.SnapshotName); err != nil {
			return "", fmt.Errorf("failed to get snapshot %s: %w", target, err)
		}

		return "", &CbtUnavailableError{Snapshot: target.String(), Reason: "no CBT base is recorded for it"}
	}

	name, cbtID, ok := strings.Cut(record, "/")
	if !ok || cbtID == "" {
		return "", &CbtUnavailableError{Snapshot: target.String(), Reason: fmt.Sprintf("its CBT base record %q is malformed", record)}
	}

	if name != base.SnapshotName {
		return "", &CbtUnavailableError{Snapshot: target.String(), Reason: fmt.Sprintf("its CBT base is %q, not %q", name, base.SnapshotName)}
	}

	return cbtID, nil
}

// snapRanges opens a CBT session on the snapshot and calls send with the ranges
// of each page that has any. In mode dirty the changes must be relative to
// baseCbtID. Once started, the session is finished on return.
func (s *Linstor) snapRanges(ctx context.Context, snap *volume.SnapshotId, mode lapi.CbtExtentsMode, baseCbtID string, startOffset int64, send func(volumeSize int64, ranges []volume.BlockRange) error) error {
	if snap.Type != volume.SnapshotTypeInCluster {
		return &CbtUnavailableError{Snapshot: snap.String(), Reason: "only in-cluster snapshots track changed blocks"}
	}

	if startOffset < 0 {
		return &OffsetOutOfRangeError{Offset: startOffset}
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if !s.claimCbtSnapshot(snap) {
		return &CbtSessionBusyError{Snapshot: snap.String()}
	}

	defer s.releaseCbtSnapshot(snap)

	node, err := s.cbtSessionNode(ctx, snap)
	if err != nil {
		return err
	}

	err = s.startCbtSession(ctx, snap, node)

	var busy *CbtSessionBusyError
	if errors.As(err, &busy) {
		// Stale, see cbtClaims: finish it and start once more. A 404 means the
		// session was finished in between; the client retries.
		if ferr := s.finishCbtSession(ctx, snap); ferr != nil {
			if nil404(ferr) != nil {
				s.log.WithError(ferr).WithField("snapshot", snap.String()).Warn("failed to finish stale CBT session")
			}

			return err
		}

		s.log.WithField("snapshot", snap.String()).Warn("finished a stale CBT session")

		if err := ctx.Err(); err != nil {
			return err
		}

		err = s.startCbtSession(ctx, snap, node)
	}

	if err != nil {
		return err
	}

	// open is true while the session is ours to finish. After a failed start,
	// startCbtSession has already decided that.
	open := true

	defer func() {
		if !open {
			return
		}

		if err := nil404(s.finishCbtSession(ctx, snap)); err != nil {
			s.log.WithError(err).WithField("snapshot", snap.String()).Error("failed to finish CBT session")
		}
	}()

	offset := startOffset
	restarted := false
	volumeSize := int64(-1)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		page, err := s.client.Resources.GetCbtExtents(ctx, snap.SourceName, snap.SnapshotName, snap.VolumeNumber, &lapi.CbtExtentsOpts{
			StartOffset: offset,
			MaxExtents:  cbtPageSize,
			Mode:        mode,
		})
		// A broken session looks like a missing one, and a session someone
		// else finished during the request answers FAIL_IN_USE.
		broken := errors.Is(err, lapi.NotFoundError) || errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInUse))
		if broken && !restarted {
			// Finish it and start a new one, once. If the finish fails, the
			// session stays ours and the deferred finish tries again.
			restarted = true

			if err := nil404(s.finishCbtSession(ctx, snap)); err != nil {
				return fmt.Errorf("failed to finish broken CBT session on snapshot %s: %w", snap, err)
			}

			open = false

			if err := ctx.Err(); err != nil {
				return err
			}

			if err := s.startCbtSession(ctx, snap, node); err != nil {
				return err
			}

			open = true

			continue
		}

		switch {
		case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailCbtFullBackupRequired)):
			reason := "the snapshot has no tracking interval to compare with"
			if mode == lapi.CbtExtentsModeZero {
				reason = "LINSTOR does not know which ranges were never written"
			}

			return &CbtUnavailableError{Snapshot: snap.String(), Reason: reason}
		case broken:
			// Not wrapping NotFoundError: the snapshot exists, its session broke twice.
			return fmt.Errorf("CBT session on snapshot %s broke again after a restart", snap)
		case err != nil:
			return fmt.Errorf("failed to get CBT extents of snapshot %s from offset %d: %w", snap, offset, err)
		}

		if volumeSize < 0 {
			if offset > page.VolumeSize {
				return &OffsetOutOfRangeError{Offset: offset, VolumeSize: page.VolumeSize}
			}

			volumeSize = page.VolumeSize
		}

		if mode != lapi.CbtExtentsModeZero && page.BaseCbtId != baseCbtID {
			return &CbtUnavailableError{Snapshot: snap.String(), Reason: fmt.Sprintf("its changes are relative to %q, not to the base %q", page.BaseCbtId, baseCbtID)}
		}

		if err := checkCbtPage(page, offset, volumeSize); err != nil {
			return fmt.Errorf("unexpected CBT extents of snapshot %s from offset %d: %w", snap, offset, err)
		}

		if ranges := cbtRanges(page.Extents, mode); len(ranges) > 0 {
			if err := send(volumeSize, ranges); err != nil {
				return err
			}
		}

		if page.NextOffset == 0 {
			return nil
		}

		offset = page.NextOffset
	}
}

// checkCbtPage verifies that a page covers [offset, next offset) without gaps,
// or up to the end of the volume on the last page. A range missing from a
// page would silently leave it out of a backup.
func checkCbtPage(page lapi.CbtExtents, offset, volumeSize int64) error {
	if page.VolumeSize != volumeSize {
		return fmt.Errorf("volume size changed from %d to %d", volumeSize, page.VolumeSize)
	}

	end := page.NextOffset
	if end == 0 {
		end = volumeSize
	} else if end <= offset {
		return fmt.Errorf("next offset %d does not move past %d", end, offset)
	}

	at := offset

	for _, e := range page.Extents {
		if e.Start != at || e.Length <= 0 {
			return fmt.Errorf("extent [%d, +%d) does not continue at %d", e.Start, e.Length, at)
		}

		at += e.Length
	}

	if at != end {
		return fmt.Errorf("extents end at %d, not at %d", at, end)
	}

	return nil
}

// cbtSessionNode checks that the snapshot can serve a CBT session for its
// volume and returns an online node that holds the snapshot and a diskful
// replica of its resource, so that LINSTOR adds no diskless replica.
func (s *Linstor) cbtSessionNode(ctx context.Context, snap *volume.SnapshotId) (string, error) {
	lsnap, err := s.client.Resources.GetSnapshot(ctx, snap.SourceName, snap.SnapshotName)
	if err != nil {
		return "", fmt.Errorf("failed to get snapshot %s: %w", snap, err)
	}

	switch {
	case slices.Contains(lsnap.Flags, lapiconsts.FlagDelete):
		return "", fmt.Errorf("snapshot %s is being deleted: %w", snap, lapi.NotFoundError)
	case !slices.Contains(lsnap.Flags, lapiconsts.FlagSuccessful):
		return "", &CbtUnavailableError{Snapshot: snap.String(), Reason: "the snapshot was not created successfully"}
	case !slices.Contains(lsnap.Flags, lapiconsts.FlagCbt):
		return "", &CbtUnavailableError{Snapshot: snap.String(), Reason: "it was not created with changed block tracking"}
	case !slices.ContainsFunc(lsnap.VolumeDefinitions, func(v lapi.SnapshotVolumeDefinition) bool { return int(v.VolumeNumber) == snap.VolumeNumber }):
		// Checked before the session, whose start copies a thick snapshot.
		return "", fmt.Errorf("snapshot %s has no volume %d: %w", snap, snap.VolumeNumber, lapi.NotFoundError)
	}

	resources, err := s.client.Resources.GetAll(ctx, snap.SourceName)
	if err != nil {
		return "", fmt.Errorf("failed to list resources of %s: %w", snap.SourceName, err)
	}

	nodes := slices.DeleteFunc(util.DeployedDiskfullyNodes(resources), func(node string) bool {
		return !slices.Contains(lsnap.Nodes, node)
	})
	if len(nodes) == 0 {
		return "", &CbtUnavailableError{Snapshot: snap.String(), Reason: "no node holds both the snapshot and a diskful replica"}
	}

	slices.Sort(nodes)

	for _, node := range nodes {
		if err := s.NodeAvailable(ctx, node); err != nil {
			s.log.WithField("node", node).WithError(err).Debug("node is not available for a CBT session")
			continue
		}

		return node, nil
	}

	return "", &CbtNodeUnavailableError{Snapshot: snap.String(), Nodes: nodes}
}

// startCbtSession starts a CBT session on the snapshot. The caller must hold
// the snapshot's claim, see claimCbtSnapshot.
func (s *Linstor) startCbtSession(ctx context.Context, snap *volume.SnapshotId, node string) error {
	// LINSTOR goes on with a start after its client went away, and a finish
	// sent before the start answered races with it. So wait for the answer
	// even when ctx is cancelled.
	startCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cbtStartTimeout)
	defer cancel()

	_, err := s.client.Resources.StartCbtSession(startCtx, snap.SourceName, snap.SnapshotName, node)
	if err == nil {
		return nil
	}

	var (
		opErr  *net.OpError
		apiErr lapi.ApiCallError
	)

	switch {
	case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInUse)):
		return &CbtSessionBusyError{Snapshot: snap.String()}
	case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailCbtFullBackupRequired)):
		// Checked before LINSTOR records a session.
		return &CbtUnavailableError{Snapshot: snap.String(), Reason: err.Error()}
	case errors.As(err, &opErr) && opErr.Op == "dial":
		// The request never reached LINSTOR.
		return fmt.Errorf("failed to start CBT session on snapshot %s: %w", snap, err)
	case !errors.As(err, &apiErr) && !errors.Is(err, lapi.NotFoundError):
		// LINSTOR did not say how the start ended, so it may still be running.
		// Keep the snapshot claimed for a while, so that no request takes
		// that session for a stale one.
		s.cbtClaims.Store(cbtClaimKey(snap), time.Now().Add(cbtStartTimeout))

		return fmt.Errorf("failed to start CBT session on snapshot %s: %w", snap, err)
	}

	// LINSTOR records the session before it creates the temporary resource and
	// keeps it if its cleanup fails.
	if ferr := nil404(s.finishCbtSession(ctx, snap)); ferr != nil {
		s.log.WithError(ferr).WithField("snapshot", snap.String()).Error("failed to finish CBT session")
	}

	switch {
	case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailCbtNotSupported)):
		return &CbtUnavailableError{Snapshot: snap.String(), Reason: err.Error()}
	case errors.Is(err, lapi.NotFoundError):
		// Not wrapped: the snapshot was just found, and this 404 may as well
		// stand for a missing node or storage pool.
		return fmt.Errorf("failed to start CBT session on snapshot %s: LINSTOR answered 404", snap)
	}

	return fmt.Errorf("failed to start CBT session on snapshot %s: %w", snap, err)
}

// claimCbtSnapshot claims the snapshot for a request of this process and
// returns false if it is claimed already. Volumes of a consistency group share
// their LINSTOR snapshot and so its session.
func (s *Linstor) claimCbtSnapshot(snap *volume.SnapshotId) bool {
	held, loaded := s.cbtClaims.LoadOrStore(cbtClaimKey(snap), time.Time{})
	if !loaded {
		return true
	}

	// A claim kept after a start without an answer ends at its time.
	until := held.(time.Time)

	return !until.IsZero() && time.Now().After(until) && s.cbtClaims.CompareAndSwap(cbtClaimKey(snap), held, time.Time{})
}

// releaseCbtSnapshot releases the claim of a request, but not one kept after a
// start without an answer.
func (s *Linstor) releaseCbtSnapshot(snap *volume.SnapshotId) {
	s.cbtClaims.CompareAndDelete(cbtClaimKey(snap), time.Time{})
}

func cbtClaimKey(snap *volume.SnapshotId) string {
	return snap.SourceName + "/" + snap.SnapshotName
}

// finishCbtSession closes the session with a context of its own, so it also
// runs when ctx was cancelled. A session left open keeps a temporary resource
// and blocks the deletion of the snapshot.
func (s *Linstor) finishCbtSession(ctx context.Context, snap *volume.SnapshotId) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cbtFinishTimeout)
	defer cancel()

	return s.client.Resources.FinishCbtSession(ctx, snap.SourceName, snap.SnapshotName)
}

// cbtRanges returns the byte ranges of one page of extents that a client has
// to read: in mode zero the ranges that may hold data, in mode dirty the ranges
// that changed since the previous CBT snapshot. Neighboring ranges are merged.
func cbtRanges(extents []lapi.CbtExtent, mode lapi.CbtExtentsMode) []volume.BlockRange {
	var ranges []volume.BlockRange

	for _, e := range extents {
		var keep bool

		switch mode {
		case lapi.CbtExtentsModeZero:
			// Only the ranges that were never written can be skipped.
			keep = !e.Zero
		default:
			// A range discarded after a write is dirty and zero, and has changed too.
			keep = e.Dirty
		}

		if !keep {
			continue
		}

		if n := len(ranges); n > 0 && ranges[n-1].Offset+ranges[n-1].Length == e.Start {
			ranges[n-1].Length += e.Length
			continue
		}

		ranges = append(ranges, volume.BlockRange{Offset: e.Start, Length: e.Length})
	}

	return ranges
}
