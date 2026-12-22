package driver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"testing"

	lapiconsts "github.com/LINBIT/golinstor"
	lapi "github.com/LINBIT/golinstor/client"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/piraeusdatastore/linstor-csi/pkg/client"
	"github.com/piraeusdatastore/linstor-csi/pkg/client/mocks"
	"github.com/piraeusdatastore/linstor-csi/pkg/linstor"
	lc "github.com/piraeusdatastore/linstor-csi/pkg/linstor/highlevelclient"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

func TestCsiBlockMetadata(t *testing.T) {
	t.Parallel()

	ranges := []volume.BlockRange{
		{Offset: 0, Length: 4096},
		{Offset: 65536, Length: 69632},
		{Offset: 1048576, Length: 65536},
	}
	bm := func(offset, size int64) *csi.BlockMetadata {
		return &csi.BlockMetadata{ByteOffset: offset, SizeBytes: size}
	}
	all := [][]*csi.BlockMetadata{{bm(0, 4096), bm(65536, 69632), bm(1048576, 65536)}}

	testcases := []struct {
		name       string
		ranges     []volume.BlockRange
		maxResults int32
		want       [][]*csi.BlockMetadata
	}{
		{
			name:   "no limit",
			ranges: ranges,
			want:   all,
		},
		{
			name:       "one per response",
			ranges:     ranges,
			maxResults: 1,
			want:       [][]*csi.BlockMetadata{{bm(0, 4096)}, {bm(65536, 69632)}, {bm(1048576, 65536)}},
		},
		{
			name:       "the last response is shorter",
			ranges:     ranges,
			maxResults: 2,
			want:       [][]*csi.BlockMetadata{{bm(0, 4096), bm(65536, 69632)}, {bm(1048576, 65536)}},
		},
		{
			name:       "limit equal to the number of ranges",
			ranges:     ranges,
			maxResults: 3,
			want:       all,
		},
		{
			name:       "limit far above the number of ranges",
			ranges:     ranges,
			maxResults: math.MaxInt32,
			want:       all,
		},
		{
			name:       "negative limit, rejected by the RPC before",
			ranges:     ranges,
			maxResults: -1,
			want:       all,
		},
		{
			name:       "one range",
			ranges:     ranges[:1],
			maxResults: 1,
			want:       [][]*csi.BlockMetadata{{bm(0, 4096)}},
		},
		{
			name:       "no ranges, no responses",
			maxResults: 2,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, csiBlockMetadata(tc.ranges, tc.maxResults))
		})
	}
}

// allocatedStream records the responses of a GetMetadataAllocated call.
type allocatedStream struct {
	grpc.ServerStream
	ctx     context.Context
	sendErr error
	sent    []*csi.GetMetadataAllocatedResponse
}

func (s *allocatedStream) Context() context.Context {
	return s.ctx
}

func (s *allocatedStream) Send(resp *csi.GetMetadataAllocatedResponse) error {
	s.sent = append(s.sent, resp)

	return s.sendErr
}

// snapshotMetadataDriver returns a driver backed by LINSTOR mocks that expect
// no calls unless the test adds them.
func snapshotMetadataDriver(t *testing.T) (*Driver, *mocks.ResourceProvider, *mocks.NodeProvider) {
	t.Helper()

	rm := mocks.NewResourceProvider(t)
	nm := mocks.NewNodeProvider(t)

	cl, err := client.NewLinstor(client.APIClient(&lc.HighLevelClient{Client: &lapi.Client{Resources: rm, Nodes: nm}}))
	require.NoError(t, err)

	d, err := NewDriver(cl)
	require.NoError(t, err)

	return d, rm, nm
}

var cbtSnapshotID = (&volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap"}).String()

func TestGetMetadataAllocatedRejectsInvalidRequests(t *testing.T) {
	t.Parallel()

	testcases := []struct {
		name string
		req  *csi.GetMetadataAllocatedRequest
	}{
		{name: "no snapshot id", req: &csi.GetMetadataAllocatedRequest{}},
		{name: "negative max_results", req: &csi.GetMetadataAllocatedRequest{SnapshotId: cbtSnapshotID, MaxResults: -1}},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// No call to LINSTOR.
			d, _, _ := snapshotMetadataDriver(t)
			stream := &allocatedStream{ctx: t.Context()}

			assert.Equal(t, codes.InvalidArgument, status.Code(d.GetMetadataAllocated(tc.req, stream)))
			assert.Empty(t, stream.sent)
		})
	}
}

func TestServeRegistersSnapshotMetadata(t *testing.T) {
	t.Parallel()

	d, _, _ := snapshotMetadataDriver(t)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)

	go func() { served <- d.Serve(ctx, listener) }()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	stream, err := csi.NewSnapshotMetadataClient(conn).GetMetadataAllocated(ctx, &csi.GetMetadataAllocatedRequest{})
	require.NoError(t, err)

	// An unregistered service would answer UNIMPLEMENTED.
	_, err = stream.Recv()
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	require.NoError(t, conn.Close())
	cancel()
	require.NoError(t, <-served)
}

func TestGetMetadataAllocatedInvalidSnapshotID(t *testing.T) {
	t.Parallel()

	// The spec answers an invalid snapshot_id with NOT_FOUND.
	d, _, _ := snapshotMetadataDriver(t)

	err := d.GetMetadataAllocated(&csi.GetMetadataAllocatedRequest{SnapshotId: "nosuchtype:///res/snap"}, &allocatedStream{ctx: t.Context()})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestGetMetadataAllocated(t *testing.T) {
	t.Parallel()

	const size = int64(1 << 20)

	// expectSession lets LINSTOR serve one page in which three ranges hold
	// data, separated by ranges that were never written.
	expectSession := func(rm *mocks.ResourceProvider, nm *mocks.NodeProvider) {
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
			Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
			VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
		}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Once()
		rm.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, mock.Anything).Return(lapi.CbtExtents{
			VolumeSize: size,
			Extents: []lapi.CbtExtent{
				{Start: 0, Length: 4096},
				{Start: 4096, Length: 61440, Zero: true},
				{Start: 65536, Length: 65536},
				{Start: 131072, Length: 393216, Zero: true},
				{Start: 524288, Length: 4096},
				{Start: 528384, Length: size - 528384, Zero: true},
			},
		}, nil).Once()
		rm.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
	}

	t.Run("max_results splits the ranges", func(t *testing.T) {
		t.Parallel()

		d, rm, nm := snapshotMetadataDriver(t)
		expectSession(rm, nm)

		stream := &allocatedStream{ctx: t.Context()}
		require.NoError(t, d.GetMetadataAllocated(&csi.GetMetadataAllocatedRequest{SnapshotId: cbtSnapshotID, MaxResults: 2}, stream))

		require.Len(t, stream.sent, 2)

		for _, resp := range stream.sent {
			assert.Equal(t, csi.BlockMetadataType_VARIABLE_LENGTH, resp.GetBlockMetadataType())
			assert.Equal(t, size, resp.GetVolumeCapacityBytes())
		}

		assert.Equal(t, []*csi.BlockMetadata{{ByteOffset: 0, SizeBytes: 4096}, {ByteOffset: 65536, SizeBytes: 65536}}, stream.sent[0].GetBlockMetadata())
		assert.Equal(t, []*csi.BlockMetadata{{ByteOffset: 524288, SizeBytes: 4096}}, stream.sent[1].GetBlockMetadata())
	})

	t.Run("nothing allocated", func(t *testing.T) {
		t.Parallel()

		// A volume that was never written ends the stream without a message.
		d, rm, nm := snapshotMetadataDriver(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
			Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
			VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
		}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Once()
		rm.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, mock.Anything).Return(lapi.CbtExtents{
			VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: size, Zero: true}},
		}, nil).Once()
		rm.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		stream := &allocatedStream{ctx: t.Context()}
		require.NoError(t, d.GetMetadataAllocated(&csi.GetMetadataAllocatedRequest{SnapshotId: cbtSnapshotID}, stream))
		assert.Empty(t, stream.sent)
	})

	// The stream must fail, not end as if complete, when LINSTOR fails or the
	// client goes away after the first message.
	for _, tc := range []struct {
		name  string
		page2 func(cancel context.CancelFunc) func(ctx context.Context, _, _ string, _ int, _ ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error)
		want  codes.Code
	}{
		{"LINSTOR fails on page 2", func(context.CancelFunc) func(context.Context, string, string, int, ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
			return func(context.Context, string, string, int, ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
				return lapi.CbtExtents{}, errors.New("drbdmeta failed")
			}
		}, codes.Internal},
		{"cancelled on page 2", func(cancel context.CancelFunc) func(context.Context, string, string, int, ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
			return func(ctx context.Context, _, _ string, _ int, _ ...*lapi.CbtExtentsOpts) (lapi.CbtExtents, error) {
				cancel()
				<-ctx.Done()

				return lapi.CbtExtents{}, ctx.Err()
			}
		}, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			d, rm, nm := snapshotMetadataDriver(t)
			rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
				Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
				VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
			}, nil).Once()
			rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
			nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Once()
			rm.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
			rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, mock.Anything).Return(lapi.CbtExtents{
				VolumeSize: size, Extents: []lapi.CbtExtent{{Start: 0, Length: 4096}}, NextOffset: 4096,
			}, nil).Once()
			rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, mock.Anything).RunAndReturn(tc.page2(cancel)).Once()
			rm.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
			rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

			stream := &allocatedStream{ctx: ctx}
			err := d.GetMetadataAllocated(&csi.GetMetadataAllocatedRequest{SnapshotId: cbtSnapshotID}, stream)

			assert.Equal(t, tc.want, status.Code(err))
			assert.Len(t, stream.sent, 1)
		})
	}

	t.Run("starting offset reaches LINSTOR", func(t *testing.T) {
		t.Parallel()

		d, rm, nm := snapshotMetadataDriver(t)
		rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
			Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
			VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
		}, nil).Once()
		rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
		nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Once()
		rm.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, mock.MatchedBy(func(opts []*lapi.CbtExtentsOpts) bool {
			return len(opts) == 1 && opts[0].StartOffset == size
		})).Return(lapi.CbtExtents{VolumeSize: size}, nil).Once()
		rm.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

		stream := &allocatedStream{ctx: t.Context()}
		require.NoError(t, d.GetMetadataAllocated(&csi.GetMetadataAllocatedRequest{SnapshotId: cbtSnapshotID, StartingOffset: size}, stream))
		assert.Empty(t, stream.sent)
	})

	t.Run("client gone", func(t *testing.T) {
		t.Parallel()

		// The status of the failed Send is returned as it is, and the session
		// is still finished.
		d, rm, nm := snapshotMetadataDriver(t)
		expectSession(rm, nm)

		stream := &allocatedStream{ctx: t.Context(), sendErr: status.Error(codes.Canceled, "context canceled")}
		err := d.GetMetadataAllocated(&csi.GetMetadataAllocatedRequest{SnapshotId: cbtSnapshotID}, stream)

		assert.Equal(t, codes.Canceled, status.Code(err))
		assert.Len(t, stream.sent, 1)
	})
}

func TestSnapshotMetadataError(t *testing.T) {
	t.Parallel()

	testcases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "offset beyond the end", err: fmt.Errorf("%w: 2097152 is outside the volume of 1048576 bytes", client.ErrOffsetOutOfRange), want: codes.OutOfRange},
		{name: "no CBT data", err: fmt.Errorf("%w for snapshot %q: no CBT", client.ErrCbtUnavailable, "snap"), want: codes.FailedPrecondition},
		{name: "session busy", err: fmt.Errorf("%w on snapshot %q", client.ErrCbtSessionBusy, "snap"), want: codes.Aborted},
		{name: "session lost", err: fmt.Errorf("%w for snapshot %q at offset 0", client.ErrCbtSessionLost, "snap"), want: codes.Aborted},
		{name: "no node online", err: fmt.Errorf("%w on snapshot %q: none of the nodes n1 that hold it with a diskful replica is online", client.ErrCbtNodeUnavailable, "snap"), want: codes.Unavailable},
		{name: "node not connected", err: fmt.Errorf("failed to start CBT session: %w", lapi.ApiCallRcErr(lapiconsts.FailNotConnected)), want: codes.Unavailable},
		{name: "snapshot not found", err: fmt.Errorf("failed to get snapshot: %w", lapi.NotFoundError), want: codes.NotFound},
		{name: "cancelled", err: context.Canceled, want: codes.Canceled},
		{name: "deadline", err: fmt.Errorf("failed to get CBT extents: %w", context.DeadlineExceeded), want: codes.DeadlineExceeded},
		{name: "status kept", err: status.Error(codes.Unavailable, "transport is closing"), want: codes.Unavailable},
		{name: "anything else", err: errors.New("unexpected CBT extents"), want: codes.Internal},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, status.Code(snapshotMetadataError("GetMetadataAllocated", cbtSnapshotID, tc.err)))
		})
	}
}

func TestPluginCapabilitiesIncludeSnapshotMetadata(t *testing.T) {
	t.Parallel()

	// The sidecar exits at startup without this capability.
	d, _, _ := snapshotMetadataDriver(t)

	resp, err := d.GetPluginCapabilities(t.Context(), &csi.GetPluginCapabilitiesRequest{})
	require.NoError(t, err)

	var types []csi.PluginCapability_Service_Type
	for _, c := range resp.GetCapabilities() {
		types = append(types, c.GetService().GetType())
	}

	assert.Contains(t, types, csi.PluginCapability_Service_SNAPSHOT_METADATA_SERVICE)
}

func TestCreateSnapshotWithoutCbtSupport(t *testing.T) {
	t.Parallel()

	// LINSTOR rejects the snapshot before creating it, so a retry cannot help.
	rm := mocks.NewResourceProvider(t)
	kv := mocks.NewKeyValueStoreProvider(t)
	remotes := mocks.NewRemoteProvider(t)

	cl, err := client.NewLinstor(client.APIClient(&lc.HighLevelClient{Client: &lapi.Client{Resources: rm, KeyValueStore: kv, Remote: remotes}}))
	require.NoError(t, err)

	d, err := NewDriver(cl)
	require.NoError(t, err)

	rm.EXPECT().GetSnapshotView(mock.Anything).Return(nil, nil).Once()
	kv.EXPECT().Get(mock.Anything, linstor.LinstorBackupKVName).Return(nil, lapi.NotFoundError).Once()
	remotes.EXPECT().GetAll(mock.Anything).Return(lapi.RemoteList{}, nil).Once()
	rm.EXPECT().CreateSnapshots(mock.Anything, mock.Anything).Return(lapi.ApiCallRcErr(lapiconsts.FailCbtNotSupported)).Once()

	_, err = d.CreateVolumeGroupSnapshot(t.Context(), &csi.CreateVolumeGroupSnapshotRequest{
		Name:            "snap",
		SourceVolumeIds: []string{"res"},
		Parameters:      map[string]string{linstor.SnapshotParameterNamespace + "/changed-block-tracking": "true"},
	})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestDeleteSnapshotWithCbtSession(t *testing.T) {
	t.Parallel()

	// The CSI spec asks for FAILED_PRECONDITION while the snapshot is in use,
	// here by a CBT session that cannot be finished.
	for _, tc := range []struct {
		name   string
		delete func(d *Driver) error
	}{
		{"snapshot", func(d *Driver) error {
			_, err := d.DeleteSnapshot(t.Context(), &csi.DeleteSnapshotRequest{SnapshotId: cbtSnapshotID})
			return err
		}},
		{"group snapshot", func(d *Driver) error {
			_, err := d.DeleteVolumeGroupSnapshot(t.Context(), &csi.DeleteVolumeGroupSnapshotRequest{GroupSnapshotId: cbtSnapshotID})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			rm := mocks.NewResourceProvider(t)
			rd := mocks.NewResourceDefinitionProvider(t)

			cl, err := client.NewLinstor(client.APIClient(&lc.HighLevelClient{Client: &lapi.Client{Resources: rm, ResourceDefinitions: rd}}))
			require.NoError(t, err)

			d, err := NewDriver(cl)
			require.NoError(t, err)

			rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
				Name: "snap", ResourceName: "res", Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
				Snapshots:         []lapi.SnapshotNode{{SnapshotName: "snap", NodeName: "n1"}},
				VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
			}, nil).Once()
			rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res"}, nil).Once()
			rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(lapi.ApiCallRcErr(lapiconsts.FailInUse)).Once()
			rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(lapi.ApiCallRcErr(lapiconsts.FailInUse)).Once()

			assert.Equal(t, codes.FailedPrecondition, status.Code(tc.delete(d)))
		})
	}
}

// deltaStream records the responses of a GetMetadataDelta call.
type deltaStream struct {
	grpc.ServerStream
	ctx     context.Context
	sendErr error
	sent    []*csi.GetMetadataDeltaResponse
}

func (s *deltaStream) Context() context.Context {
	return s.ctx
}

func (s *deltaStream) Send(resp *csi.GetMetadataDeltaResponse) error {
	s.sent = append(s.sent, resp)

	return s.sendErr
}

func TestGetMetadataDeltaRejectsInvalidRequests(t *testing.T) {
	t.Parallel()

	snapshotID := func(source, name string) string {
		return (&volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: source, SnapshotName: name}).String()
	}

	testcases := []struct {
		name string
		req  *csi.GetMetadataDeltaRequest
		want codes.Code
	}{
		{name: "no base", req: &csi.GetMetadataDeltaRequest{TargetSnapshotId: cbtSnapshotID}, want: codes.InvalidArgument},
		{name: "no target", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: snapshotID("res", "base")}, want: codes.InvalidArgument},
		{name: "negative max_results", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: snapshotID("res", "base"), TargetSnapshotId: cbtSnapshotID, MaxResults: -1}, want: codes.InvalidArgument},
		{name: "base of another volume", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: snapshotID("other", "base"), TargetSnapshotId: cbtSnapshotID}, want: codes.InvalidArgument},
		{name: "base of another volume number", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: (&volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", VolumeNumber: 1, SnapshotName: "base"}).String(), TargetSnapshotId: cbtSnapshotID}, want: codes.InvalidArgument},
		{name: "base is the target", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: cbtSnapshotID, TargetSnapshotId: cbtSnapshotID}, want: codes.InvalidArgument},
		{name: "invalid base", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: "nosuchtype:///res/base", TargetSnapshotId: cbtSnapshotID}, want: codes.NotFound},
		{name: "invalid target", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: snapshotID("res", "base"), TargetSnapshotId: "nosuchtype:///res/snap"}, want: codes.NotFound},
		{name: "legacy base", req: &csi.GetMetadataDeltaRequest{BaseSnapshotId: "snapshot-1234", TargetSnapshotId: cbtSnapshotID}, want: codes.FailedPrecondition},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// No call to LINSTOR.
			d, _, _ := snapshotMetadataDriver(t)
			stream := &deltaStream{ctx: t.Context()}

			assert.Equal(t, tc.want, status.Code(d.GetMetadataDelta(tc.req, stream)))
			assert.Empty(t, stream.sent)
		})
	}
}

func TestGetMetadataDelta(t *testing.T) {
	t.Parallel()

	const size = int64(1 << 20)

	for _, tc := range []struct {
		name    string
		sendErr error
	}{
		{"all sent", nil},
		{"client gone", status.Error(codes.Canceled, "context canceled")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			rm := mocks.NewResourceProvider(t)
			nm := mocks.NewNodeProvider(t)
			rd := mocks.NewResourceDefinitionProvider(t)

			cl, err := client.NewLinstor(client.APIClient(&lc.HighLevelClient{Client: &lapi.Client{Resources: rm, Nodes: nm, ResourceDefinitions: rd}}))
			require.NoError(t, err)

			d, err := NewDriver(cl)
			require.NoError(t, err)

			rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{
				Name: "res", Props: map[string]string{linstor.PropertyCbtBasePrefix + "snap": "base/A53B547A6589E9D2"},
			}, nil).Once()
			rm.EXPECT().GetSnapshot(mock.Anything, "res", "snap").Return(lapi.Snapshot{
				Nodes: []string{"n1"}, Flags: []string{lapiconsts.FlagSuccessful, lapiconsts.FlagCbt},
				VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0}},
			}, nil).Once()
			rm.EXPECT().GetAll(mock.Anything, "res").Return([]lapi.Resource{{Name: "res", NodeName: "n1"}}, nil).Once()
			nm.EXPECT().Get(mock.Anything, "n1").Return(lapi.Node{Name: "n1", ConnectionStatus: "ONLINE"}, nil).Once()
			rm.EXPECT().StartCbtSession(mock.Anything, "res", "snap", "n1").Return(lapi.CbtSession{}, nil).Once()
			rm.EXPECT().GetCbtExtents(mock.Anything, "res", "snap", 0, mock.MatchedBy(func(opts []*lapi.CbtExtentsOpts) bool {
				return len(opts) == 1 && opts[0].Mode == lapi.CbtExtentsModeDirty && opts[0].StartOffset == 4096
			})).Return(lapi.CbtExtents{
				BaseCbtId: "A53B547A6589E9D2", VolumeSize: size,
				Extents: []lapi.CbtExtent{{Start: 4096, Length: 4096, Dirty: true}, {Start: 8192, Length: 8192}, {Start: 16384, Length: size - 16384, Dirty: true}},
			}, nil).Once()
			rm.EXPECT().GetCbtSession(mock.Anything, "res", "snap").Return(lapi.CbtSession{}, nil).Once()
			rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()

			baseID := (&volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "base"}).String()
			stream := &deltaStream{ctx: t.Context(), sendErr: tc.sendErr}

			err = d.GetMetadataDelta(&csi.GetMetadataDeltaRequest{
				BaseSnapshotId: baseID, TargetSnapshotId: cbtSnapshotID, StartingOffset: 4096, MaxResults: 1,
			}, stream)
			if tc.sendErr != nil {
				// The status of the failed Send is returned as it is, and the
				// session is still finished.
				assert.Equal(t, codes.Canceled, status.Code(err))
				assert.Len(t, stream.sent, 1)

				return
			}

			require.NoError(t, err)
			require.Len(t, stream.sent, 2)

			for _, resp := range stream.sent {
				assert.Equal(t, csi.BlockMetadataType_VARIABLE_LENGTH, resp.GetBlockMetadataType())
				assert.Equal(t, size, resp.GetVolumeCapacityBytes())
			}

			assert.Equal(t, []*csi.BlockMetadata{{ByteOffset: 4096, SizeBytes: 4096}}, stream.sent[0].GetBlockMetadata())
			assert.Equal(t, []*csi.BlockMetadata{{ByteOffset: 16384, SizeBytes: size - 16384}}, stream.sent[1].GetBlockMetadata())
		})
	}
}
