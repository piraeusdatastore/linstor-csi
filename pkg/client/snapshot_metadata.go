package client

import (
	"context"
	"errors"
	"fmt"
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
			return fmt.Errorf("%w for snapshot %s: only in-cluster snapshots track changed blocks", ErrCbtUnavailable, snap)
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

		return "", fmt.Errorf("%w for snapshot %s: no CBT base is recorded for it", ErrCbtUnavailable, target)
	}

	name, cbtID, ok := strings.Cut(record, "/")
	if !ok || cbtID == "" {
		return "", fmt.Errorf("%w for snapshot %s: its CBT base record %q is malformed", ErrCbtUnavailable, target, record)
	}

	if name != base.SnapshotName {
		return "", fmt.Errorf("%w for snapshot %s: its CBT base is %q, not %q", ErrCbtUnavailable, target, name, base.SnapshotName)
	}

	return cbtID, nil
}

// snapRanges reads the snapshot through a CBT session and calls send with the
// ranges of each page that has any. In mode dirty the changes must be relative
// to baseCbtID. The last request that uses the session finishes it.
func (s *Linstor) snapRanges(ctx context.Context, snap *volume.SnapshotId, mode lapi.CbtExtentsMode, baseCbtID string, startOffset int64, send func(volumeSize int64, ranges []volume.BlockRange) error) error {
	if snap.Type != volume.SnapshotTypeInCluster {
		return fmt.Errorf("%w for snapshot %s: only in-cluster snapshots track changed blocks", ErrCbtUnavailable, snap)
	}

	if startOffset < 0 {
		return fmt.Errorf("%w: %d is negative", ErrOffsetOutOfRange, startOffset)
	}

	node, err := s.cbtSessionNode(ctx, snap)
	if err != nil {
		return err
	}

	sess, err := s.joinCbtSession(ctx, snap, node)
	if err != nil {
		return err
	}

	defer s.leaveCbtSession(ctx, snap, sess)

	offset := startOffset
	volumeSize := int64(-1)

	for {
		page, err := s.client.Resources.GetCbtExtents(ctx, snap.SourceName, snap.SnapshotName, snap.VolumeNumber, &lapi.CbtExtentsOpts{
			StartOffset: offset,
			Mode:        mode,
		})

		switch {
		case errors.Is(err, lapi.NotFoundError):
			// The session is gone or broken, so later requests must not join it.
			s.forgetCbtSession(snap, sess)

			if err := s.checkSnapshotExists(ctx, snap); err != nil {
				return err
			}

			return fmt.Errorf("%w for snapshot %s at offset %d", ErrCbtSessionLost, snap, offset)
		case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailCbtFullBackupRequired)):
			reason := "the snapshot has no tracking interval to compare with"
			if mode == lapi.CbtExtentsModeZero {
				reason = "LINSTOR does not know which ranges were never written"
			}

			return fmt.Errorf("%w for snapshot %s: %s", ErrCbtUnavailable, snap, reason)
		case err != nil:
			return fmt.Errorf("failed to get CBT extents of snapshot %s from offset %d: %w", snap, offset, err)
		}

		if volumeSize < 0 {
			if offset > page.VolumeSize {
				return fmt.Errorf("%w: %d is outside the volume of %d bytes", ErrOffsetOutOfRange, offset, page.VolumeSize)
			}

			volumeSize = page.VolumeSize
		}

		if mode != lapi.CbtExtentsModeZero && page.BaseCbtId != baseCbtID {
			return fmt.Errorf("%w for snapshot %s: its changes are relative to %q, not to the base %q", ErrCbtUnavailable, snap, page.BaseCbtId, baseCbtID)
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
		return "", fmt.Errorf("%w for snapshot %s: the snapshot was not created successfully", ErrCbtUnavailable, snap)
	case !slices.Contains(lsnap.Flags, lapiconsts.FlagCbt):
		return "", fmt.Errorf("%w for snapshot %s: it was not created with changed block tracking", ErrCbtUnavailable, snap)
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
		return "", fmt.Errorf("%w for snapshot %s: no node holds both the snapshot and a diskful replica", ErrCbtUnavailable, snap)
	}

	slices.Sort(nodes)

	for _, node := range nodes {
		if err := s.NodeAvailable(ctx, node); err != nil {
			s.log.WithField("node", node).WithError(err).Debug("node is not available for a CBT session")
			continue
		}

		return node, nil
	}

	return "", fmt.Errorf("%w for snapshot %s: none of the nodes %s that hold it with a diskful replica is online", ErrCbtNodeUnavailable, snap, strings.Join(nodes, ", "))
}

func (s *Linstor) startCbtSession(ctx context.Context, snap *volume.SnapshotId, node string) (string, error) {
	// LINSTOR goes on with a start after its client went away. Waiting for the
	// answer even when ctx is cancelled tells whether a session was started, so
	// that it is finished and not left to Cbt/SessionIdleTimeout.
	startCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cbtStartTimeout)
	defer cancel()

	session, err := s.client.Resources.StartCbtSession(startCtx, snap.SourceName, snap.SnapshotName, node)

	switch {
	case err == nil:
		return session.ResourceName, nil
	case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInUse)):
		return "", fmt.Errorf("%w for snapshot %s: another session is open; LINSTOR finishes an idle one after Cbt/SessionIdleTimeout", ErrCbtSessionBusy, snap)
	case errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailCbtFullBackupRequired)), errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailCbtNotSupported)):
		return "", fmt.Errorf("%w for snapshot %s: %w", ErrCbtUnavailable, snap, err)
	case errors.Is(err, lapi.NotFoundError):
		if err := s.checkSnapshotExists(startCtx, snap); err != nil {
			return "", err
		}

		// Not wrapped: the snapshot exists, so a node, a storage pool or the
		// session is gone.
		return "", fmt.Errorf("failed to start CBT session on snapshot %s: LINSTOR answered 404", snap)
	}

	// LINSTOR cleans up after a failed start. If the answer got lost, the
	// session is left to Cbt/SessionIdleTimeout or SnapDelete.
	return "", fmt.Errorf("failed to start CBT session on snapshot %s: %w", snap, err)
}

// checkSnapshotExists tells a snapshot that is deleted or being deleted, for
// which it returns NotFoundError, from the other reasons for a 404 of a CBT
// session request.
func (s *Linstor) checkSnapshotExists(ctx context.Context, snap *volume.SnapshotId) error {
	lsnap, err := s.client.Resources.GetSnapshot(ctx, snap.SourceName, snap.SnapshotName)
	if err != nil {
		return fmt.Errorf("failed to get snapshot %s: %w", snap, err)
	}

	if slices.Contains(lsnap.Flags, lapiconsts.FlagDelete) {
		return fmt.Errorf("snapshot %s is being deleted: %w", snap, lapi.NotFoundError)
	}

	return nil
}

// cbtSession is a CBT session this process started on a LINSTOR snapshot.
// Volumes of a consistency group share their LINSTOR snapshot and so its
// session: the requests for them use one session, and the last one finishes it.
type cbtSession struct {
	// users is the number of requests that use the session, guarded by
	// Linstor.cbtMu.
	users int
	// ready is closed once the start has ended and rscName and err are set.
	ready chan struct{}
	// finished is closed once the last request is done with the session.
	finished chan struct{}
	// rscName is the temporary resource of the session. LINSTOR does not record
	// who started a session, but each start creates a new temporary resource.
	rscName string
	err     error
}

// joinCbtSession returns the session of this process on the snapshot, and
// starts it on node if there is none.
func (s *Linstor) joinCbtSession(ctx context.Context, snap *volume.SnapshotId, node string) (*cbtSession, error) {
	key := cbtSessionKey(snap)

	for {
		s.cbtMu.Lock()

		sess, joined := s.cbtSessions[key]
		if joined && sess.users == 0 {
			// The last request is finishing it, and a start before that would
			// find the snapshot busy.
			s.cbtMu.Unlock()

			select {
			case <-sess.finished:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		if !joined {
			if s.cbtSessions == nil {
				s.cbtSessions = make(map[string]*cbtSession)
			}

			sess = &cbtSession{ready: make(chan struct{}), finished: make(chan struct{})}
			s.cbtSessions[key] = sess
		}

		sess.users++
		s.cbtMu.Unlock()

		if joined {
			select {
			case <-sess.ready:
			case <-ctx.Done():
				s.leaveCbtSession(ctx, snap, sess)

				return nil, ctx.Err()
			}
		} else {
			sess.rscName, sess.err = s.startCbtSession(ctx, snap, node)
			close(sess.ready)
		}

		if sess.err != nil {
			s.leaveCbtSession(ctx, snap, sess)

			return nil, sess.err
		}

		return sess, nil
	}
}

// leaveCbtSession ends the use of the session by a request. The last request
// finishes it.
func (s *Linstor) leaveCbtSession(ctx context.Context, snap *volume.SnapshotId, sess *cbtSession) {
	s.cbtMu.Lock()
	sess.users--
	last := sess.users == 0
	s.cbtMu.Unlock()

	if !last {
		return
	}

	if sess.err == nil {
		if err := s.finishOwnCbtSession(ctx, snap, sess.rscName); err != nil {
			s.log.WithError(err).WithField("snapshot", snap.String()).Error("failed to finish CBT session")
		}
	}

	s.forgetCbtSession(snap, sess)
	close(sess.finished)
}

// forgetCbtSession lets the next request on the snapshot start a new session.
func (s *Linstor) forgetCbtSession(snap *volume.SnapshotId, sess *cbtSession) {
	s.cbtMu.Lock()
	defer s.cbtMu.Unlock()

	if s.cbtSessions[cbtSessionKey(snap)] == sess {
		delete(s.cbtSessions, cbtSessionKey(snap))
	}
}

// cbtSessionInUse reports whether a request of this process uses a CBT session
// on the snapshot that is not known to be lost.
func (s *Linstor) cbtSessionInUse(snap *volume.SnapshotId) bool {
	s.cbtMu.Lock()
	defer s.cbtMu.Unlock()

	_, ok := s.cbtSessions[cbtSessionKey(snap)]

	return ok
}

func cbtSessionKey(snap *volume.SnapshotId) string {
	return snap.SourceName + "/" + snap.SnapshotName
}

// finishOwnCbtSession finishes the session on the snapshot only if LINSTOR shows
// it as ours, see cbtSession.rscName. A broken session is left to
// Cbt/SessionIdleTimeout: LINSTOR answers 404 for it, as for a missing one.
func (s *Linstor) finishOwnCbtSession(ctx context.Context, snap *volume.SnapshotId, rscName string) error {
	getCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cbtFinishTimeout)
	defer cancel()

	open, err := s.client.Resources.GetCbtSession(getCtx, snap.SourceName, snap.SnapshotName)

	switch {
	case errors.Is(err, lapi.NotFoundError):
		s.log.WithField("snapshot", snap.String()).Info("CBT session is gone or broken, leaving it to LINSTOR")

		return nil
	case err != nil:
		return fmt.Errorf("failed to get CBT session on snapshot %s: %w", snap, err)
	case open.ResourceName != rscName:
		s.log.WithField("snapshot", snap.String()).Info("CBT session was replaced by another caller's, leaving it open")

		return nil
	}

	return nil404(s.finishCbtSession(ctx, snap))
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
