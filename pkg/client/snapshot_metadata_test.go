package client

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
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
// on n3, and every node online. LINSTOR answers one lookup of the snapshot,
// expectCbtSnapshot adds more.
func cbtSnapshotClient(t *testing.T) (*Linstor, *mocks.ResourceProvider) {
	cl, rm, nm := cbtTestClient(t)
	expectCbtSnapshot(rm)
	nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Maybe()

	return cl, rm
}

// expectCbtSnapshot lets LINSTOR answer one more lookup of the snapshot of
// cbtSnapshotClient, which has the volumes 0 and 1.
func expectCbtSnapshot(rm *mocks.ResourceProvider) {
	rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
		Name: "snap", ResourceName: "res", Nodes: []string{"n2", "n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
		VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}, {VolumeNumber: 1}},
	}, nil).Once()
	rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{
		{Name: "res", NodeName: "n3", Flags: []string{lapiconsts.FlagDiskless, lapiconsts.FlagDrbdDiskless, lapiconsts.FlagTieBreaker}},
		{Name: "res", NodeName: "n2"},
		{Name: "res", NodeName: "n1"},
	}, nil).Once()
}

// expectFinish lets LINSTOR show the session that was started, then answer
// its finish with err.
func expectFinish(rm *mocks.ResourceProvider, err error) {
	rm.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
	rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(err).Once()
}

// goSnapAllocated runs SnapAllocated in a goroutine, see result.
func goSnapAllocated(cl *Linstor, ctx context.Context, snap *volume.SnapshotId) <-chan error {
	ch := make(chan error, 1)

	go func() {
		ch <- cl.SnapAllocated(ctx, snap, 0, func(int64, []volume.BlockRange) error { return nil })
	}()

	return ch
}

// cbtSessionUsers returns the number of requests that use the session of this
// process on snap, 0 if there is none.
func cbtSessionUsers(cl *Linstor, snap *volume.SnapshotId) int {
	cl.cbtMu.Lock()
	defer cl.cbtMu.Unlock()

	if sess, ok := cl.cbtSessions[cbtSessionKey(snap)]; ok {
		return sess.users
	}

	return 0
}

// result waits for the result of a request run in a goroutine, so that a
// request that hangs fails the test instead of blocking it.
func result(t *testing.T, ch <-chan error) error {
	t.Helper()

	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the request did not return")

		return nil
	}
}

// extentsOpts matches the opts argument of GetCbtExtents.
func extentsOpts(offset int64, mode lapi.CbtExtentsMode) []*lapi.CbtExtentsOpts {
	return []*lapi.CbtExtentsOpts{{StartOffset: offset, Mode: mode}}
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
	// vol1 is the second volume of snap, as in a consistency group snapshot.
	vol1 := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap", VolumeNumber: 1}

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
		expectFinish(m, nil)

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Equal(t, []sentRanges{
			{size, []volume.BlockRange{{Offset: 0, Length: 4096}}},
			{size, []volume.BlockRange{{Offset: 983040, Length: 65536}}},
		}, got)
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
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
		expectFinish(m, nil)

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got)))
		assert.Len(t, got, 2)
	})

	t.Run("offset at the end", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(size, zero)).Return(lapi.CbtExtents{VolumeSize: size}, nil).Once()
		expectFinish(m, nil)

		var got []sentRanges
		require.NoError(t, cl.SnapAllocated(context.Background(), snap, size, collectRanges(t, &got)))
		assert.Empty(t, got)
	})

	t.Run("offset beyond the end", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(size+1, zero)).Return(lapi.CbtExtents{VolumeSize: size}, nil).Once()
		expectFinish(m, nil)

		err := cl.SnapAllocated(context.Background(), snap, size+1, collectRanges(t, new([]sentRanges)))
		require.ErrorIs(t, err, ErrOffsetOutOfRange)
		assert.ErrorContains(t, err, fmt.Sprintf("volume of %d bytes", size))
	})

	for _, tc := range []struct {
		name string
		// current and err are LINSTOR's answer when asked for the session at the
		// finish.
		current lapi.CbtSession
		err     error
	}{
		{"session broken during the request", lapi.CbtSession{}, lapi.NotFoundError},
		{"session replaced during the request", lapi.CbtSession{ResourceName: "theirs"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// The client gets the first page and can continue after it.
			cl, m := cbtSnapshotClient(t)
			m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{ResourceName: "ours"}, nil).Once()
			m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
				VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
			}, nil).Once()
			m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
			m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Name: "snap"}, nil).Once()
			m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(tc.current, tc.err).Once()

			var got []sentRanges

			err := cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, &got))
			require.ErrorIs(t, err, ErrCbtSessionLost)
			assert.NotErrorIs(t, err, lapi.NotFoundError, "the snapshot exists, so this is not NOT_FOUND")
			assert.Equal(t, []sentRanges{{size, []volume.BlockRange{{Offset: 0, Length: 65536}}}}, got)
			assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
		})
	}

	t.Run("continue after another request's session is gone", func(t *testing.T) {
		t.Parallel()

		// The request for volume 0 still sends its data while the one for
		// volume 1 fails and continues.
		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{ResourceName: "first"}, nil).Once()
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{ResourceName: "second"}, nil).Once()

		// Each session is looked at once, by its last request.
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{ResourceName: "second"}, nil).Times(2)
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 1, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 1, extentsOpts(65536, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Name: "snap"}, nil).Once()
		expectCbtSnapshot(m)
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 1, extentsOpts(65536, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 65536, Length: size - 65536}},
		}, nil).Once()

		sending := make(chan struct{})
		proceed := make(chan struct{})
		first := make(chan error, 1)

		go func() {
			first <- cl.SnapAllocated(context.Background(), snap, 0, func(int64, []volume.BlockRange) error {
				close(sending)
				<-proceed

				return nil
			})
		}()

		<-sending

		var got []sentRanges

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), vol1, 0, collectRanges(t, &got)), ErrCbtSessionLost)
		require.NoError(t, cl.SnapAllocated(context.Background(), vol1, 65536, func(volumeSize int64, ranges []volume.BlockRange) error {
			// The first request ends while this one still uses the session.
			close(proceed)
			require.NoError(t, result(t, first))
			assert.Equal(t, 1, cbtSessionUsers(cl, snap))

			return collectRanges(t, &got)(volumeSize, ranges)
		}))
		assert.Equal(t, []sentRanges{
			{size, []volume.BlockRange{{Offset: 0, Length: 65536}}},
			{size, []volume.BlockRange{{Offset: 65536, Length: size - 65536}}},
		}, got)
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	for name, err := range map[string]error{
		"snapshot deleted during the request": lapi.NotFoundError,
		"snapshot cannot be checked":          errors.New("connection reset"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// The 404 of a deleted snapshot looks like the one of a broken session.
			cl, m := cbtSnapshotClient(t)
			m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
			m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
			m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{}, err).Once()
			m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, lapi.NotFoundError).Once()

			require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), err)
		})
	}

	t.Run("snapshot being deleted during the request", func(t *testing.T) {
		t.Parallel()

		// LINSTOR still shows a snapshot while it deletes it.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, lapi.NotFoundError).Once()
		m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Name: "snap", Flags: []string{lapiconsts.FlagDelete}}, nil).Once()
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, lapi.NotFoundError).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
	})

	t.Run("session of another caller", func(t *testing.T) {
		t.Parallel()

		// LINSTOR does not record who opened a session. It may belong to
		// another controller replica, so it is not finished.
		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), ErrCbtSessionBusy)
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	t.Run("start without an answer", func(t *testing.T) {
		t.Parallel()

		// LINSTOR may still be starting the session, so it is not finished, and
		// a later request asks LINSTOR again.
		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, context.DeadlineExceeded).Once()
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), context.DeadlineExceeded)
		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), ErrCbtSessionBusy)
	})

	t.Run("volumes of a group share the session", func(t *testing.T) {
		t.Parallel()

		// Volumes of a consistency group share the LINSTOR snapshot: one
		// session for both requests, finished by the last one.
		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

		started := make(chan struct{})
		proceed := make(chan struct{})

		var read atomic.Int32

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").RunAndReturn(func(context.Context, string, string, string) (lapi.CbtSession, error) {
			close(started)
			<-proceed

			return lapi.CbtSession{}, nil
		}).Once()

		for _, vol := range []int{0, 1} {
			m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", vol, extentsOpts(0, zero)).RunAndReturn(func(context.Context, string, string, int, ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
				read.Add(1)

				return lapi.CbtExtents{VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}}}, nil
			}).Once()
		}

		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(context.Context, string, string) error {
			assert.EqualValues(t, 2, read.Load(), "the session is finished after both requests")

			return nil
		}).Once()

		first := goSnapAllocated(cl, context.Background(), snap)

		<-started

		second := goSnapAllocated(cl, context.Background(), vol1)

		require.Eventually(t, func() bool { return cbtSessionUsers(cl, snap) == 2 }, 5*time.Second, time.Millisecond)
		close(proceed)

		require.NoError(t, result(t, first))
		require.NoError(t, result(t, second))
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	t.Run("request cancelled while waiting for the start", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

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
		expectFinish(m, nil)

		first := goSnapAllocated(cl, context.Background(), snap)

		<-started

		ctx, cancel := context.WithCancel(context.Background())
		second := goSnapAllocated(cl, ctx, vol1)

		require.Eventually(t, func() bool { return cbtSessionUsers(cl, snap) == 2 }, 5*time.Second, time.Millisecond)
		cancel()
		require.ErrorIs(t, result(t, second), context.Canceled)

		close(proceed)
		require.NoError(t, result(t, first))
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	t.Run("shared start fails", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

		started := make(chan struct{})
		proceed := make(chan struct{})

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").RunAndReturn(func(context.Context, string, string, string) (lapi.CbtSession, error) {
			close(started)
			<-proceed

			return lapi.CbtSession{}, apiCallError(lapiconsts.FailInUse)
		}).Once()

		first := goSnapAllocated(cl, context.Background(), snap)

		<-started

		second := goSnapAllocated(cl, context.Background(), vol1)

		require.Eventually(t, func() bool { return cbtSessionUsers(cl, snap) == 2 }, 5*time.Second, time.Millisecond)
		close(proceed)

		require.ErrorIs(t, result(t, first), ErrCbtSessionBusy)
		require.ErrorIs(t, result(t, second), ErrCbtSessionBusy)
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	t.Run("shared start fails after its request was cancelled", func(t *testing.T) {
		t.Parallel()

		// The second request must not get the cancellation of the first one.
		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{})
		proceed := make(chan struct{})

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").RunAndReturn(func(context.Context, string, string, string) (lapi.CbtSession, error) {
			close(started)
			<-proceed

			return lapi.CbtSession{}, lapi.NotFoundError
		}).Once()

		first := goSnapAllocated(cl, ctx, snap)

		<-started

		second := goSnapAllocated(cl, context.Background(), vol1)

		require.Eventually(t, func() bool { return cbtSessionUsers(cl, snap) == 2 }, 5*time.Second, time.Millisecond)
		m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").RunAndReturn(func(ctx context.Context, _, _ string, _ ...*lapi.ListOpts) (lapi.Snapshot, error) {
			if err := ctx.Err(); err != nil {
				return lapi.Snapshot{}, err
			}

			return lapi.Snapshot{}, lapi.NotFoundError
		}).Once()
		cancel()
		close(proceed)

		require.Error(t, result(t, first))
		require.ErrorIs(t, result(t, second), lapi.NotFoundError)
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	t.Run("cancelled", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		ctx, cancel := context.WithCancel(context.Background())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 65536}}, NextOffset: 65536,
		}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(65536, zero)).RunAndReturn(func(ctx context.Context, _, _ string, _ int, _ ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
			return lapi.CbtExtents{}, ctx.Err()
		}).Once()
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(ctx context.Context, _, _ string) (lapi.CbtSession, error) {
			assert.NoError(t, ctx.Err(), "finish must not use the cancelled context")

			return lapi.CbtSession{}, nil
		}).Once()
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
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).RunAndReturn(func(ctx context.Context, _, _ string, _ int, _ ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
			return lapi.CbtExtents{}, ctx.Err()
		}).Once()
		expectFinish(m, nil)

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
		expectFinish(m, nil)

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
		expectFinish(m, nil)

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.ApiCallRcErr(lapiconsts.FailNotConnected))
	})

	t.Run("no tracking data in zero mode", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{}, apiCallError(lapiconsts.FailCbtFullBackupRequired)).Once()
		expectFinish(m, nil)

		err := cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges)))
		require.ErrorIs(t, err, ErrCbtUnavailable)
		assert.ErrorContains(t, err, "never written")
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
		expectFinish(m, errors.New("cannot delete temporary resource"))

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.ErrorLevel, hook.LastEntry().Level)
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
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
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, lapi.NotFoundError).Once()

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.InfoLevel, hook.LastEntry().Level)
	})

	t.Run("session replaced before the finish", func(t *testing.T) {
		t.Parallel()

		// LINSTOR finished ours as idle and another caller started one: it is
		// left open.
		cl, m := cbtSnapshotClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{ResourceName: "ours"}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{ResourceName: "theirs"}, nil).Once()

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.InfoLevel, hook.LastEntry().Level)
	})

	t.Run("session cannot be shown at the finish", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, errors.New("connection reset")).Once()

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.ErrorLevel, hook.LastEntry().Level)
	})

	t.Run("request during the finish", func(t *testing.T) {
		t.Parallel()

		// A request that comes while the last one finishes the session waits
		// for the finish, and then starts a session of its own.
		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

		finishing := make(chan struct{})
		proceed := make(chan struct{})

		var finished atomic.Bool

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").RunAndReturn(func(context.Context, string, string, string) (lapi.CbtSession, error) {
			assert.True(t, finished.Load(), "the new session starts after the finish")

			return lapi.CbtSession{}, nil
		}).Once()

		for _, vol := range []int{0, 1} {
			m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", vol, extentsOpts(0, zero)).Return(lapi.CbtExtents{
				VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
			}, nil).Once()
		}

		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(context.Context, string, string) error {
			close(finishing)
			<-proceed
			finished.Store(true)

			return nil
		}).Once()
		expectFinish(m, nil)

		first := goSnapAllocated(cl, context.Background(), snap)

		<-finishing

		second := goSnapAllocated(cl, context.Background(), vol1)

		// Gives the second request time to start a session too early.
		time.Sleep(50 * time.Millisecond)
		close(proceed)

		require.NoError(t, result(t, first))
		require.NoError(t, result(t, second))
		assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
	})

	t.Run("request cancelled during the finish", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		expectCbtSnapshot(m)

		finishing := make(chan struct{})
		proceed := make(chan struct{})

		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, zero)).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size}},
		}, nil).Once()
		m.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").RunAndReturn(func(context.Context, string, string) error {
			close(finishing)
			<-proceed

			return nil
		}).Once()

		first := goSnapAllocated(cl, context.Background(), snap)

		<-finishing

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		require.ErrorIs(t, cl.SnapAllocated(ctx, vol1, 0, collectRanges(t, new([]sentRanges))), context.Canceled)
		close(proceed)
		require.NoError(t, result(t, first))
	})

	t.Run("volume not in the snapshot", func(t *testing.T) {
		t.Parallel()

		cl, rm, _ := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
			Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
		}, nil).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), vol1, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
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
			expectFinish(m, nil)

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
		expectFinish(m, nil)

		require.ErrorContains(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), "volume size changed")
	})

	for _, tc := range []struct {
		name string
		err  error
		want func(t *testing.T, err error)
	}{
		{"start: CBT not supported", apiCallError(lapiconsts.FailCbtNotSupported), func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrCbtUnavailable)
		}},
		{"start: node not connected", apiCallError(lapiconsts.FailNotConnected), func(t *testing.T, err error) {
			require.ErrorIs(t, err, lapi.ApiCallRcErr(lapiconsts.FailNotConnected))
		}},
		{"start: 404", lapi.NotFoundError, func(t *testing.T, err error) {
			require.Error(t, err)
			assert.NotErrorIs(t, err, lapi.NotFoundError, "the snapshot was just found, so this is not NOT_FOUND")
		}},
		{"start: full backup required", apiCallError(lapiconsts.FailCbtFullBackupRequired), func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrCbtUnavailable)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cl, m := cbtSnapshotClient(t)
			// Nothing is finished: LINSTOR cleans up after a failed start.
			m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, tc.err).Once()

			if errors.Is(tc.err, lapi.NotFoundError) {
				m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Name: "snap"}, nil).Once()
			}

			tc.want(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
			assert.Zero(t, cbtSessionUsers(cl, snap), "no session is left")
		})
	}

	t.Run("snapshot deleted before the start", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, lapi.NotFoundError).Once()
		m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{}, lapi.NotFoundError).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.NotFoundError)
	})

	t.Run("snapshot cannot be checked after a start 404", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, lapi.NotFoundError).Once()
		m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{}, errors.New("connection reset")).Once()

		err := cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges)))
		require.ErrorContains(t, err, "connection reset")
		assert.NotErrorIs(t, err, lapi.NotFoundError)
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
		expectFinish(rm, nil)

		require.NoError(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))))
	})

	t.Run("all nodes offline", func(t *testing.T) {
		t.Parallel()

		cl, rm, nm := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}}}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "OFFLINE"}, nil).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), ErrCbtNodeUnavailable)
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

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), ErrCbtUnavailable)
	})

	for _, tc := range []struct {
		name    string
		flags   []string
		wantErr func(t *testing.T, err error)
	}{
		{"snapshot without CBT", []string{lapiconsts.FlagSuccessful}, func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrCbtUnavailable)
		}},
		{"failed snapshot", []string{lapiconsts.FlagCbt}, func(t *testing.T, err error) {
			require.ErrorIs(t, err, ErrCbtUnavailable)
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

	t.Run("resources cannot be listed", func(t *testing.T) {
		t.Parallel()

		cl, rm, _ := cbtTestClient(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
			Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt}, VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
		}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return(nil, apiCallError(lapiconsts.FailNotConnected)).Once()

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, 0, collectRanges(t, new([]sentRanges))), lapi.ApiCallRcErr(lapiconsts.FailNotConnected))
	})

	t.Run("S3 snapshot", func(t *testing.T) {
		t.Parallel()

		cl, _, _ := cbtTestClient(t)
		s3 := &volume.SnapshotId{Type: volume.SnapshotTypeS3, SourceName: "res", SnapshotName: "snap"}

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), s3, 0, collectRanges(t, new([]sentRanges))), ErrCbtUnavailable)
	})

	t.Run("negative offset", func(t *testing.T) {
		t.Parallel()

		cl, _, _ := cbtTestClient(t)

		require.ErrorIs(t, cl.SnapAllocated(context.Background(), snap, -1, collectRanges(t, new([]sentRanges))), ErrOffsetOutOfRange)
	})

	t.Run("cancelled before the start", func(t *testing.T) {
		t.Parallel()

		// No session start: starting a session may copy a thick snapshot.
		cl, m, _ := cbtTestClient(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// golinstor answers a cancelled request with ctx.Err().
		m.EXPECT().GetSnapshot(mock.Anything, "res", "snap").RunAndReturn(func(ctx context.Context, _, _ string, _ ...*lapi.ListOpts) (lapi.Snapshot, error) {
			return lapi.Snapshot{}, ctx.Err()
		}).Once()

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
		expectFinish(m, nil)

		err := cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 0, collectRanges(t, new([]sentRanges)))
		require.ErrorIs(t, err, ErrCbtUnavailable)
		assert.ErrorContains(t, err, "tracking interval")
	})

	t.Run("other base", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(0, dirty)).Return(lapi.CbtExtents{
			BaseCbtId: "7C2E19B04D8A3F65", VolumeSize: 1048576, Extents: []lapi.CbtExtent{{Start: 0, Length: 1048576, Dirty: true}},
		}, nil).Once()
		expectFinish(m, nil)

		err := cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 0, func(int64, []volume.BlockRange) error {
			t.Error("nothing may be sent for another base")
			return nil
		})
		require.ErrorIs(t, err, ErrCbtUnavailable)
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
		expectFinish(m, nil)

		require.ErrorIs(t, cl.snapRanges(context.Background(), snap, dirty, "A53B547A6589E9D2", 0, collectRanges(t, new([]sentRanges))), ErrCbtUnavailable)
	})

	t.Run("offset at the end", func(t *testing.T) {
		t.Parallel()

		cl, m := cbtSnapshotClient(t)
		m.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		m.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, extentsOpts(1048576, dirty)).Return(lapi.CbtExtents{BaseCbtId: "A53B547A6589E9D2", VolumeSize: 1048576}, nil).Once()
		expectFinish(m, nil)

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
			Extents: []lapi.CbtExtent{{Start: 0, Length: 4096}, {Start: 4096, Length: 4096, Dirty: true}, {Start: 8192, Length: 4096, Dirty: true}, {Start: 12288, Length: size - 12288}},
		}, nil).Once()
		expectFinish(m, nil)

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
		{"record without a CBT ID", "base/", "malformed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// No session: the delta cannot be served anyway.
			cl, rm, _ := cbtTestClient(t)
			withCbtBase(t, cl, tc.record)

			if tc.record == "" {
				rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{Name: "snap"}, nil).Once()
			}

			err := cl.SnapDelta(context.Background(), base, target, 0, collectRanges(t, new([]sentRanges)))
			require.ErrorIs(t, err, ErrCbtUnavailable)
			assert.ErrorContains(t, err, tc.reason)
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

		require.ErrorIs(t, cl.SnapDelta(context.Background(), s3("base"), target, 0, collectRanges(t, new([]sentRanges))), ErrCbtUnavailable)
		require.ErrorIs(t, cl.SnapDelta(context.Background(), base, s3("snap"), 0, collectRanges(t, new([]sentRanges))), ErrCbtUnavailable)
	})
}
