package client

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"syscall"
	"testing"
	"time"

	lapiconsts "github.com/LINBIT/golinstor"
	lapi "github.com/LINBIT/golinstor/client"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/piraeusdatastore/linstor-csi/pkg/client/mocks"
	"github.com/piraeusdatastore/linstor-csi/pkg/linstor"
	lc "github.com/piraeusdatastore/linstor-csi/pkg/linstor/highlevelclient"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

func TestCbtRanges(t *testing.T) {
	t.Parallel()

	// LINSTOR's extents cover the volume from the start offset on without gaps.
	dirtyPage := []lapi.CbtExtent{
		{Start: 0, Length: 4096, Dirty: true},
		{Start: 4096, Length: 61440},
		{Start: 65536, Length: 65536, Dirty: true, Zero: true},
		{Start: 131072, Length: 4096, Dirty: true},
		{Start: 135168, Length: 913408, Zero: true},
	}

	testcases := []struct {
		name    string
		extents []lapi.CbtExtent
		mode    lapi.CbtExtentsMode
		want    []volume.BlockRange
	}{
		{
			name:    "discarded range counts as changed",
			extents: dirtyPage,
			mode:    lapi.CbtExtentsModeDirty,
			want:    []volume.BlockRange{{Offset: 0, Length: 4096}, {Offset: 65536, Length: 69632}},
		},
		{
			name: "zero mode, a volume after its first writes",
			// Seen on LVM thin: the first chunk and the chunk holding DRBD's
			// metadata are written when the volume is created.
			extents: []lapi.CbtExtent{
				{Start: 0, Length: 65536},
				{Start: 65536, Length: 1077542912, Zero: true},
				{Start: 1077608448, Length: 57344},
			},
			mode: lapi.CbtExtentsModeZero,
			want: []volume.BlockRange{{Offset: 0, Length: 65536}, {Offset: 1077608448, Length: 57344}},
		},
		{
			name:    "dirty mode ignores ranges that are only zero",
			extents: []lapi.CbtExtent{{Start: 0, Length: 65536, Zero: true}, {Start: 65536, Length: 4096}},
			mode:    lapi.CbtExtentsModeDirty,
		},
		{
			name: "touching changes merge into one range",
			extents: []lapi.CbtExtent{
				{Start: 0, Length: 4096, Dirty: true},
				{Start: 4096, Length: 4096, Dirty: true, Zero: true},
				{Start: 8192, Length: 4096, Dirty: true},
			},
			mode: lapi.CbtExtentsModeDirty,
			want: []volume.BlockRange{{Offset: 0, Length: 12288}},
		},
		{
			name:    "whole volume changed",
			extents: []lapi.CbtExtent{{Start: 0, Length: 1073741824, Dirty: true}},
			mode:    lapi.CbtExtentsModeDirty,
			want:    []volume.BlockRange{{Offset: 0, Length: 1073741824}},
		},
		{
			name:    "page clipped to a start offset mid-volume",
			extents: []lapi.CbtExtent{{Start: 1050000, Length: 64112, Dirty: true}, {Start: 1114112, Length: 4096}},
			mode:    lapi.CbtExtentsModeDirty,
			want:    []volume.BlockRange{{Offset: 1050000, Length: 64112}},
		},
		{
			name:    "page clipped to the last byte",
			extents: []lapi.CbtExtent{{Start: 1073741823, Length: 1, Dirty: true}},
			mode:    lapi.CbtExtentsModeDirty,
			want:    []volume.BlockRange{{Offset: 1073741823, Length: 1}},
		},
		{
			name:    "clipped first extent is never written",
			extents: []lapi.CbtExtent{{Start: 1050000, Length: 100, Zero: true}, {Start: 1050100, Length: 4096}},
			mode:    lapi.CbtExtentsModeZero,
			want:    []volume.BlockRange{{Offset: 1050100, Length: 4096}},
		},
		{
			name: "empty page",
			mode: lapi.CbtExtentsModeZero,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, cbtRanges(tc.extents, tc.mode))
		})
	}
}

// apiCallError returns the error LINSTOR answers with for the given return code.
func apiCallError(retCode uint64) error {
	return lapi.ApiCallError{{RetCode: int64(retCode)}}
}

// cbtTestClient returns a client backed by resource and node mocks.
func cbtTestClient(t *testing.T) (*Linstor, *mocks.ResourceProvider, *mocks.NodeProvider) {
	rm := mocks.NewResourceProvider(t)
	nm := mocks.NewNodeProvider(t)
	cl := &Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: rm, Nodes: nm}}, log: logrus.WithField("test", t.Name())}

	return cl, rm, nm
}

// cbtSnapshotClient returns a client whose LINSTOR has the CBT snapshot "snap"
// of resource "res" on n1 and n2, diskful replicas on n1 and n2, a tie-breaker
// on n3, and every node online.
func cbtSnapshotClient(t *testing.T) (*Linstor, *mocks.ResourceProvider) {
	cl, rm, nm := cbtTestClient(t)
	rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
		Name: "snap", ResourceName: "res", Nodes: []string{"n2", "n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
		VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
	}, nil).Once()
	rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{
		{Name: "res", NodeName: "n3", Flags: []string{lapiconsts.FlagDiskless, lapiconsts.FlagDrbdDiskless, lapiconsts.FlagTieBreaker}},
		{Name: "res", NodeName: "n2"},
		{Name: "res", NodeName: "n1"},
	}, nil).Once()
	nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Maybe()

	return cl, rm
}

// extentsOpts matches the opts argument of GetCbtExtents.
func extentsOpts(offset int64, mode lapi.CbtExtentsMode) []*lapi.CbtExtentsOpts {
	return []*lapi.CbtExtentsOpts{{StartOffset: offset, MaxExtents: cbtPageSize, Mode: mode}}
}

type sentRanges struct {
	volumeSize int64
	ranges     []volume.BlockRange
}

// collectRanges records every call of send and checks that the ranges of all calls
// are in order without overlap, as one stream must be.
func collectRanges(t *testing.T, got *[]sentRanges) func(int64, []volume.BlockRange) error {
	return func(volumeSize int64, ranges []volume.BlockRange) error {
		end := int64(0)

		for _, c := range *got {
			last := c.ranges[len(c.ranges)-1]
			end = last.Offset + last.Length
		}

		for _, r := range ranges {
			assert.GreaterOrEqual(t, r.Offset, end, "ranges overlap or go back")
			end = r.Offset + r.Length
		}

		*got = append(*got, sentRanges{volumeSize, ranges})

		return nil
	}
}

func TestSnapAllocated(t *testing.T) {
	t.Parallel()

	snap := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap"}

	const size = 1048576

	zero := lapi.CbtExtentsModeZero

	t.Run("two pages", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 4096}, {Start: 4096, Length: 61440, Zero: true}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 65536, Length: 917504, Zero: true}, {Start: 983040, Length: 65536}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Equal(t, []sentRanges{
			{size, []volume.BlockRange{{Offset: 0, Length: 4096}}},
			{size, []volume.BlockRange{{Offset: 983040, Length: 65536}}},
		}, got)
		assert.True(t, cl.claimCbtSnapshot(snap), "the claim is released")
	})

	t.Run("ranges touching at a page boundary", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 65536, Length: size - 65536}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Len(t, got, 2)
	})

	t.Run("offset at the end", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(size, zero)).Return(lapi.CbtExtents{VolumeSize: size}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, size, collectRanges(t, &got)))
		assert.Empty(t, got)
	})

	t.Run("offset beyond the end", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(size+1, zero)).Return(lapi.CbtExtents{VolumeSize: size}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var outOfRange *OffsetOutOfRangeError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, size+1, collectRanges(t, new([]sentRanges))), &outOfRange)
		assert.Equal(t, int64(size), outOfRange.VolumeSize)
	})

	t.Run("broken session", func(t *testing.T) {
		t.Parallel()

		// The session breaks after page 1 was sent; the new one continues at
		// page 2 without sending anything twice.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Twice()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 65536, Length: 4096}, {Start: 69632, Length: size - 69632, Zero: true}},
		}, nil).Once()
		// The missing session cannot be finished either, which must not stop the restart.
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(lapi.NotFoundError).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Equal(t, []sentRanges{
			{size, []volume.BlockRange{{Offset: 0, Length: 65536}}},
			{size, []volume.BlockRange{{Offset: 65536, Length: 4096}}},
		}, got)
	})

	t.Run("broken twice", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Twice()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Twice()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Twice()

		err := cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges)))
		require.Error(t, err)
		assert.NotErrorIs(t, err, lapi.NotFoundError, "the snapshot exists, so this is not NOT_FOUND")
	})

	t.Run("session finished by someone else", func(t *testing.T) {
		t.Parallel()

		// LINSTOR answers FAIL_IN_USE when the session is closed during the
		// request; the restart continues at the same offset.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Twice()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, apiCallError(lapiconsts.FailInUse)).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Twice()

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Equal(t, []sentRanges{{size, []volume.BlockRange{{Offset: 0, Length: size}}}}, got)
	})

	t.Run("restart finds the snapshot busy", func(t *testing.T) {
		t.Parallel()

		// Someone else started a session between our finish and our start:
		// their session must survive.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()

		var busy *CbtSessionBusyError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &busy)
	})

	t.Run("stale session", func(t *testing.T) {
		t.Parallel()

		// No request of this process holds the snapshot, so the session was
		// left by a previous process.
		cl, m := cbtSnapshotClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(context.Context, string, string) error {
			assert.False(t, cl.claimCbtSnapshot(snap), "the claim is held until the session is finished")

			return nil
		}).Once()

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Equal(t, []sentRanges{{size, []volume.BlockRange{{Offset: 0, Length: size}}}}, got)
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	})

	t.Run("stale session cannot be finished", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(apiCallError(lapiconsts.FailInUse)).Once()

		var busy *CbtSessionBusyError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &busy)
		assert.True(t, cl.claimCbtSnapshot(snap), "the claim is released")
	})

	t.Run("session gone before the finish", func(t *testing.T) {
		t.Parallel()

		// Someone finished it in between: busy, and the client retries.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(lapi.NotFoundError).Once()

		var busy *CbtSessionBusyError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &busy)
	})

	t.Run("busy again after finishing a stale session", func(t *testing.T) {
		t.Parallel()

		// Another process started a session in between: it is not finished.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Twice()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var busy *CbtSessionBusyError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &busy)
	})

	t.Run("cancelled while finishing a stale session", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		ctx, cancel := context.WithCancel(context.Background())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(context.Context, string, string) error {
			cancel()

			return nil
		}).Once()

		require.ErrorIs(t, cl.SnapAllocated(ctx, snap, 0, collectRanges(t, new([]sentRanges))), context.Canceled)
	})

	t.Run("start without an answer keeps the claim", func(t *testing.T) {
		t.Parallel()

		// LINSTOR may still be starting the session: no request may finish it as
		// a stale one until the start would have timed out.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, context.DeadlineExceeded).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), context.DeadlineExceeded)
		assert.False(t, cl.claimCbtSnapshot(snap), "the claim is kept")

		cl.cbtClaims.Store(cbtClaimKey(snap), time.Now().Add(-time.Second))
		assert.True(t, cl.claimCbtSnapshot(snap), "the claim ends at its time")
	})

	t.Run("claimed by another request", func(t *testing.T) {
		t.Parallel()

		// Volumes of a consistency group share the LINSTOR snapshot and so its
		// session. Busy without asking LINSTOR.
		cl, _, _ := cbtTestClient(t)

		vol1 := *snap
		vol1.VolumeNumber = 1
		require.True(t, cl.claimCbtSnapshot(&vol1))

		var busy *CbtSessionBusyError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &busy)
	})

	t.Run("concurrent requests", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		started := make(chan struct{})
		proceed := make(chan struct{})

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").RunAndReturn(func(context.Context, string, string, string) (lapi.CbtSession, error) {
			close(started)
			<-proceed

			return lapi.CbtSession{}, nil
		}).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		first := make(chan error, 1)

		go func() {
			first <- cl.SnapAllocated(context.Background(), snap, 0, func(int64, []volume.BlockRange) error { return nil })
		}()

		<-started

		err := cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges)))

		close(proceed)

		var busy *CbtSessionBusyError

		require.ErrorAs(t, err, &busy)
		require.NoError(t, <-first)
	})

	t.Run("cancelled", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		ctx, cancel := context.WithCancel(context.Background())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(ctx context.Context, _, _ string) error {
			assert.NoError(t, ctx.Err(), "finish must not use the cancelled context")

			_, ok := ctx.Deadline()
			assert.True(t, ok, "finish must have a timeout")

			return nil
		}).Once()

		err := cl.SnapAllocated(ctx, snap, 0, func(int64, []volume.BlockRange) error {
			cancel()
			return nil
		})
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("start outlives the request", func(t *testing.T) {
		t.Parallel()

		// LINSTOR goes on with a start after its client went away: wait for the
		// answer, then finish the session.
		cl, m := cbtSnapshotClient(t)
		ctx, cancel := context.WithCancel(context.Background())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").RunAndReturn(func(ctx context.Context, _, _, _ string) (lapi.CbtSession, error) {
			cancel()

			assert.NoError(t, ctx.Err(), "start must not use the request's context")

			_, ok := ctx.Deadline()
			assert.True(t, ok, "start must have a timeout")

			return lapi.CbtSession{}, nil
		}).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		require.ErrorIs(t, cl.SnapAllocated(ctx, snap, 0, collectRanges(t, new([]sentRanges))), context.Canceled)
	})

	t.Run("send fails", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		sendErr := errors.New("client gone")

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, func(int64, []volume.BlockRange) error { return sendErr }), sendErr)
	})

	t.Run("LINSTOR fails on page 2", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{}, apiCallError(lapiconsts.FailNotConnected)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.ApiCallRcErr(lapiconsts.FailNotConnected))
	})

	t.Run("no tracking data in zero mode", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, apiCallError(lapiconsts.FailCbtFullBackupRequired)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var unavailable *CbtUnavailableError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &unavailable)
		assert.Contains(t, unavailable.Reason, "never written")
	})

	t.Run("finish fails", func(t *testing.T) {
		t.Parallel()

		// All data went out: a failed finish is logged, not returned, so the
		// client keeps its complete result.
		cl, m := cbtSnapshotClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(errors.New("cannot delete temporary resource")).Once()

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.ErrorLevel, hook.LastEntry().Level)
		assert.True(t, cl.claimCbtSnapshot(snap), "the claim is released")
	})

	t.Run("session already gone at the finish", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(lapi.NotFoundError).Once()

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		assert.Empty(t, hook.AllEntries())
	})

	t.Run("cancelled while restarting", func(t *testing.T) {
		t.Parallel()

		// No new session for a client that is gone, and none to finish.
		cl, m := cbtSnapshotClient(t)
		ctx, cancel := context.WithCancel(context.Background())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(context.Context, string, string) error {
			cancel()

			return nil
		}).Once()

		require.ErrorIs(t, cl.SnapAllocated(ctx, snap, 0, collectRanges(t, new([]sentRanges))), context.Canceled)
	})

	t.Run("volume not in the snapshot", func(t *testing.T) {
		t.Parallel()

		cl, rm, _ := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
			Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
		}, nil).Once()

		vol1 := *snap
		vol1.VolumeNumber = 1

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), &vol1, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
	})

	for _, tc := range []struct {
		name   string
		offset int64
		page   lapi.CbtExtents
	}{
		{"gap in a page", 0, lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 4096}, {Start: 8192, Length: size - 8192}}}},
		{"page ends early", 0, lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 4096}}}},
		{"page starts before the offset", 4096, lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}}}},
		{"next offset does not move", 4096, lapi.CbtExtents{VolumeSize: size, NextOffset: 4096}},
		{"extent without length", 0, lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 0}, {Start: 0, Length: size}}}},
		{"extent with negative length", 0, lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size + 4096}, {Start: size + 4096, Length: -4096}}}},
		{"extents out of order", 0, lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 4096, Length: size - 4096}, {Start: 0, Length: 4096}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cl, m := cbtSnapshotClient(t)
			m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
			m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(tc.offset, zero)).Return(tc.page, nil).Once()
			m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

			require.ErrorContains(t, cl.SnapAllocated(context.Background(), snap, tc.offset, collectRanges(t, new([]sentRanges))), "unexpected CBT extents")
		})
	}

	t.Run("volume size changes", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{
			VolumeSize: 2 * size, Extents: []lapi.CbtExtent{{Start: 65536, Length: 2*size - 65536}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		require.ErrorContains(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), "volume size changed")
	})

	for _, tc := range []struct {
		name   string
		err    error
		want   func(t *testing.T, err error)
		finish bool
		// kept: the snapshot stays claimed after a start without an answer.
		kept bool
	}{
		{"start: CBT not supported", apiCallError(lapiconsts.FailCbtNotSupported), func(t *testing.T, err error) {
			var unavailable *CbtUnavailableError

			require.ErrorAs(t, err, &unavailable)
		}, true, false},
		// LINSTOR may keep a session after an error, if its own cleanup failed.
		{"start: node not connected", apiCallError(lapiconsts.FailNotConnected), func(t *testing.T, err error) {
			require.ErrorIs(t, err, lapi.ApiCallRcErr(lapiconsts.FailNotConnected))
		}, true, false},
		{"start: 404", lapi.NotFoundError, func(t *testing.T, err error) {
			require.Error(t, err)
			assert.NotErrorIs(t, err, lapi.NotFoundError, "the snapshot was just found, so this is not NOT_FOUND")
		}, true, false},
		// An error status without a LINSTOR body comes from a proxy: LINSTOR may
		// still be starting the session, so it is not finished.
		{"start: server error without body", io.EOF, func(t *testing.T, err error) {
			require.ErrorIs(t, err, io.EOF)
		}, false, true},
		{"start: full backup required", apiCallError(lapiconsts.FailCbtFullBackupRequired), func(t *testing.T, err error) {
			var unavailable *CbtUnavailableError

			require.ErrorAs(t, err, &unavailable)
		}, false, false},
		{"start: request never sent", &url.Error{Op: "Post", URL: "http://linstor", Err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}}, func(t *testing.T, err error) {
			require.ErrorIs(t, err, syscall.ECONNREFUSED)
		}, false, false},
		{"start: connection lost after sending", &url.Error{Op: "Post", URL: "http://linstor", Err: &net.OpError{Op: "read", Err: syscall.ECONNRESET}}, func(t *testing.T, err error) {
			require.Error(t, err)
		}, false, true},
		{"start: no answer", context.DeadlineExceeded, func(t *testing.T, err error) {
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cl, m := cbtSnapshotClient(t)
			m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, tc.err).Once()

			if tc.finish {
				// LINSTOR keeps a session if its own cleanup failed.
				m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
			}

			tc.want(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
			assert.Equal(t, !tc.kept, cl.claimCbtSnapshot(snap), "the snapshot is claimed only after a start without an answer")
		})
	}

	t.Run("finish after a failed start fails", func(t *testing.T) {
		t.Parallel()

		// The start error is returned; the failed finish is only logged.
		cl, m := cbtSnapshotClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailNotConnected)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(errors.New("cannot delete temporary resource")).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.ApiCallRcErr(lapiconsts.FailNotConnected))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.ErrorLevel, hook.LastEntry().Level)
	})

	t.Run("restart gets no answer", func(t *testing.T) {
		t.Parallel()

		// One finish for the broken session. The session LINSTOR may still
		// start is left to a later request; the deferred finish must not race
		// with it.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, context.DeadlineExceeded).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), context.DeadlineExceeded)
	})

	t.Run("broken session cannot be finished", func(t *testing.T) {
		t.Parallel()

		// The session stays ours, so no new start, and the deferred finish
		// tries once more.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(errors.New("cannot delete temporary resource")).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		require.ErrorContains(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), "failed to finish broken CBT session")
	})

	t.Run("first node offline", func(t *testing.T) {
		t.Parallel()

		cl, rm, nm := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Nodes: []string{"n1", "n2"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}}}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}, {Name: "res", NodeName: "n2"}}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "OFFLINE"}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n2").Return(lapi.Node{Name: "n2", ConnectionStatus: "ONLINE"}, nil).Once()
		rm.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n2").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size, Zero: true}}}, nil).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
	})

	t.Run("all nodes offline", func(t *testing.T) {
		t.Parallel()

		cl, rm, nm := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}}}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "OFFLINE"}, nil).Once()

		var unavailable *CbtNodeUnavailableError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &unavailable)
	})

	t.Run("no diskful replica with the snapshot", func(t *testing.T) {
		t.Parallel()

		// n1 holds the snapshot but its replica lost the disk since; n2 has a
		// disk but no snapshot.
		cl, rm, _ := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}}}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{
			{Name: "res", NodeName: "n1", Flags: []string{lapiconsts.FlagDiskless, lapiconsts.FlagDrbdDiskless}},
			{Name: "res", NodeName: "n2"},
		}, nil).Once()

		var unavailable *CbtUnavailableError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), &unavailable)
	})

	for _, tc := range []struct {
		name    string
		flags   []string
		wantErr func(t *testing.T, err error)
	}{
		{"snapshot without CBT", []string{lapiconsts.FlagSuccessful}, func(t *testing.T, err error) {
			var unavailable *CbtUnavailableError

			require.ErrorAs(t, err, &unavailable)
		}},
		{"failed snapshot", []string{lapiconsts.FlagCbt}, func(t *testing.T, err error) {
			var unavailable *CbtUnavailableError

			require.ErrorAs(t, err, &unavailable)
		}},
		{"snapshot being deleted", []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt, lapiconsts.FlagDelete}, func(t *testing.T, err error) {
			require.ErrorIs(t, err, lapi.NotFoundError)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cl, rm, _ := cbtTestClient(t)
			rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Nodes: []string{"n1"}, Flags: tc.flags}, nil).Once()

			tc.wantErr(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		})
	}

	t.Run("snapshot not found", func(t *testing.T) {
		t.Parallel()

		cl, rm, _ := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{}, lapi.NotFoundError).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
	})

	t.Run("S3 snapshot", func(t *testing.T) {
		t.Parallel()

		cl, _, _ := cbtTestClient(t)
		s3 := &volume.SnapshotId{Type: volume.SnapshotTypeS3, SourceName: "res", SnapshotName: "snap"}

		var unavailable *CbtUnavailableError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), s3, 0, collectRanges(t, new([]sentRanges))), &unavailable)
	})

	t.Run("negative offset", func(t *testing.T) {
		t.Parallel()

		cl, _, _ := cbtTestClient(t)

		var outOfRange *OffsetOutOfRangeError

		require.ErrorAs(t, cl.SnapAllocated(context.Background(), snap, -1, collectRanges(t, new([]sentRanges))), &outOfRange)
	})

	t.Run("cancelled before the start", func(t *testing.T) {
		t.Parallel()

		// No call to LINSTOR: starting a session may copy a thick snapshot.
		cl, _, _ := cbtTestClient(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		require.ErrorIs(t, cl.SnapAllocated(ctx, snap, 0, collectRanges(t, new([]sentRanges))), context.Canceled)
	})
}

func TestSnapRangesDirty(t *testing.T) {
	t.Parallel()

	snap := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap"}
	dirty := lapi.CbtExtentsModeDirty

	t.Run("first CBT snapshot", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, dirty)).Return(lapi.CbtExtents{}, apiCallError(lapiconsts.FailCbtFullBackupRequired)).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var unavailable *CbtUnavailableError

		require.ErrorAs(t, cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 0, collectRanges(t, new([]sentRanges))), &unavailable)
		assert.Contains(t, unavailable.Reason, "tracking interval")
	})

	t.Run("other base", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, dirty)).Return(lapi.CbtExtents{
			BaseCbtId: "7C2E19B04D8A3F65", VolumeSize: 1048576, Extents: []lapi.CbtExtent{{Start: 0, Length: 1048576, Dirty: true}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var unavailable *CbtUnavailableError

		err := cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 0, func(int64, []volume.BlockRange) error {
			t.Error("nothing may be sent for another base")
			return nil
		})
		require.ErrorAs(t, err, &unavailable)
	})

	t.Run("other base on page 2", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, dirty)).Return(lapi.CbtExtents{
			BaseCbtId: "A53B547A6589E9D2", VolumeSize: 1048576, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536, Dirty: true}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, dirty)).Return(lapi.CbtExtents{
			BaseCbtId: "7C2E19B04D8A3F65", VolumeSize: 1048576, Extents: []lapi.CbtExtent{{Start: 65536, Length: 983040}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var unavailable *CbtUnavailableError

		require.ErrorAs(t, cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 0, collectRanges(t, new([]sentRanges))), &unavailable)
	})

	t.Run("offset at the end", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(1048576, dirty)).Return(lapi.CbtExtents{BaseCbtId: "A53B547A6589E9D2", VolumeSize: 1048576}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var got []sentRanges
		require.NoError(t, cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 1048576, collectRanges(t, &got)))
		assert.Empty(t, got)
	})
}

// withCbtBase gives cl the resource definition "res" with record as the CBT base
// of "snap", or no record if it is empty.
func withCbtBase(t *testing.T, cl *Linstor, record string) {
	var props map[string]string
	if record != "" {
		props = map[string]string{linstor.PropertyCbtBasePrefix + "snap": record}
	}

	rd := mocks.NewResourceDefinitionProvider(t)
	rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", Props: props}, nil).Once()
	cl.client.ResourceDefinitions = rd
}

func TestSnapDelta(t *testing.T) {
	t.Parallel()

	base := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "base"}
	target := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap"}
	dirty := lapi.CbtExtentsModeDirty

	const size = 1048576

	t.Run("changed ranges since the base", func(t *testing.T) {
		t.Parallel()

		// The base is not looked up: it may already be deleted.
		cl, m := cbtSnapshotClient(t)
		withCbtBase(t, cl, "base/A53B547A6589E9D2")
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, dirty)).Return(lapi.CbtExtents{
			BaseCbtId: "A53B547A6589E9D2", VolumeSize: size,
			Extents: []lapi.CbtExtent{{Start: 0, Length: 4096}, {Start: 4096, Length: 8192, Dirty: true}, {Start: 12288, Length: size - 12288}},
		}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		var got []sentRanges
		require.NoError(t, cl.SnapDelta(context.Background(), base, target, 0, collectRanges(t, &got)))
		assert.Equal(t, []sentRanges{{size, []volume.BlockRange{{Offset: 4096, Length: 8192}}}}, got)
	})

	t.Run("target gone", func(t *testing.T) {
		t.Parallel()

		// Its record was removed with it.
		cl, rm, _ := cbtTestClient(t)
		withCbtBase(t, cl, "")
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{}, lapi.NotFoundError).Once()

		require.ErrorIs(t, cl.SnapDelta(context.Background(), base, target, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
	})

	for _, tc := range []struct {
		name   string
		record string
		reason string
	}{
		{"no base recorded", "", "no CBT base is recorded"},
		{"another base recorded", "older/A53B547A6589E9D2", `its CBT base is "older"`},
		{"malformed record", "base", "malformed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// No session: the delta cannot be served anyway.
			cl, rm, _ := cbtTestClient(t)
			withCbtBase(t, cl, tc.record)

			if tc.record == "" {
				rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Name: "snap"}, nil).Once()
			}

			var unavailable *CbtUnavailableError

			require.ErrorAs(t, cl.SnapDelta(context.Background(), base, target, 0, collectRanges(t, new([]sentRanges))), &unavailable)
			assert.Contains(t, unavailable.Reason, tc.reason)
		})
	}

	t.Run("resource definition gone", func(t *testing.T) {
		t.Parallel()

		cl, _, _ := cbtTestClient(t)
		rd := mocks.NewResourceDefinitionProvider(t)
		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{}, lapi.NotFoundError).Once()

		cl.client.ResourceDefinitions = rd

		require.ErrorIs(t, cl.SnapDelta(context.Background(), base, target, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
	})

	t.Run("backups", func(t *testing.T) {
		t.Parallel()

		s3 := func(name string) *volume.SnapshotId {
			return &volume.SnapshotId{Type: volume.SnapshotTypeS3, Remote: "bucket", SourceName: "res", SnapshotName: name}
		}

		// No call to LINSTOR.
		cl, _, _ := cbtTestClient(t)

		var unavailable *CbtUnavailableError

		require.ErrorAs(t, cl.SnapDelta(context.Background(), s3("base"), target, 0, collectRanges(t, new([]sentRanges))), &unavailable)
		require.ErrorAs(t, cl.SnapDelta(context.Background(), base, s3("snap"), 0, collectRanges(t, new([]sentRanges))), &unavailable)
	})
}
