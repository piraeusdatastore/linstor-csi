package driver

import (
	"context"
	"errors"
	"slices"

	lc "github.com/LINBIT/golinstor"
	lapi "github.com/LINBIT/golinstor/client"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/piraeusdatastore/linstor-csi/pkg/client"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

// GetMetadataAllocated https://github.com/container-storage-interface/spec/blob/v1.14.0/spec.md#getmetadataallocated-rpc
func (d *Driver) GetMetadataAllocated(req *csi.GetMetadataAllocatedRequest, stream csi.SnapshotMetadata_GetMetadataAllocatedServer) error {
	if req.GetSnapshotId() == "" {
		return missingAttr("GetMetadataAllocated", "", "SnapshotId")
	}

	if req.GetMaxResults() < 0 {
		return status.Errorf(codes.InvalidArgument, "GetMetadataAllocated failed for %s: max_results %d is negative", req.GetSnapshotId(), req.GetMaxResults())
	}

	snap, err := volume.ParseSnapshotId(req.GetSnapshotId())
	if err != nil {
		return status.Errorf(codes.NotFound, "GetMetadataAllocated failed for %s: %v", req.GetSnapshotId(), err)
	}

	err = d.linstorClient.SnapAllocated(stream.Context(), snap, req.GetStartingOffset(), func(volumeSize int64, ranges []volume.BlockRange) error {
		for _, metadata := range csiBlockMetadata(ranges, req.GetMaxResults()) {
			if err := stream.Send(&csi.GetMetadataAllocatedResponse{
				BlockMetadataType:   csi.BlockMetadataType_VARIABLE_LENGTH,
				VolumeCapacityBytes: volumeSize,
				BlockMetadata:       metadata,
			}); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		// Streaming calls bypass the interceptor in Serve that logs failed calls.
		d.log.WithError(err).WithField("snapshot", req.GetSnapshotId()).Error("GetMetadataAllocated failed")

		return snapshotMetadataError("GetMetadataAllocated", req.GetSnapshotId(), err)
	}

	return nil
}

// GetMetadataDelta https://github.com/container-storage-interface/spec/blob/v1.14.0/spec.md#getmetadatadelta-rpc
func (d *Driver) GetMetadataDelta(req *csi.GetMetadataDeltaRequest, stream csi.SnapshotMetadata_GetMetadataDeltaServer) error {
	if req.GetBaseSnapshotId() == "" {
		return missingAttr("GetMetadataDelta", req.GetTargetSnapshotId(), "BaseSnapshotId")
	}

	if req.GetTargetSnapshotId() == "" {
		return missingAttr("GetMetadataDelta", "", "TargetSnapshotId")
	}

	if req.GetMaxResults() < 0 {
		return status.Errorf(codes.InvalidArgument, "GetMetadataDelta failed for %s: max_results %d is negative", req.GetTargetSnapshotId(), req.GetMaxResults())
	}

	base, err := volume.ParseSnapshotId(req.GetBaseSnapshotId())
	if err != nil {
		return status.Errorf(codes.NotFound, "GetMetadataDelta failed for %s: base %s: %v", req.GetTargetSnapshotId(), req.GetBaseSnapshotId(), err)
	}

	target, err := volume.ParseSnapshotId(req.GetTargetSnapshotId())
	if err != nil {
		return status.Errorf(codes.NotFound, "GetMetadataDelta failed for %s: %v", req.GetTargetSnapshotId(), err)
	}

	// The sidecar passes the base on without checking it. A CBT id belongs to a
	// snapshot of the whole resource, so the volume number is checked too. Other
	// snapshot types track no changes, which SnapDelta reports.
	inCluster := base.Type == volume.SnapshotTypeInCluster && target.Type == volume.SnapshotTypeInCluster
	if inCluster && (base.Source() != target.Source() || base.SnapshotName == target.SnapshotName) {
		return status.Errorf(codes.InvalidArgument, "GetMetadataDelta failed for %s: base %s must be another snapshot of the same volume", req.GetTargetSnapshotId(), req.GetBaseSnapshotId())
	}

	err = d.linstorClient.SnapDelta(stream.Context(), base, target, req.GetStartingOffset(), func(volumeSize int64, ranges []volume.BlockRange) error {
		for _, metadata := range csiBlockMetadata(ranges, req.GetMaxResults()) {
			if err := stream.Send(&csi.GetMetadataDeltaResponse{
				BlockMetadataType:   csi.BlockMetadataType_VARIABLE_LENGTH,
				VolumeCapacityBytes: volumeSize,
				BlockMetadata:       metadata,
			}); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		d.log.WithError(err).WithField("snapshot", req.GetTargetSnapshotId()).WithField("base", req.GetBaseSnapshotId()).Error("GetMetadataDelta failed")

		return snapshotMetadataError("GetMetadataDelta", req.GetTargetSnapshotId(), err)
	}

	return nil
}

// snapshotMetadataError maps an error of a SnapshotMetadata call to its gRPC
// status. An error that already is a status, such as a failed Send, is kept.
func snapshotMetadataError(method, snapshotID string, err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}

	var (
		outOfRange  *client.OffsetOutOfRangeError
		unavailable *client.CbtUnavailableError
		busy        *client.CbtSessionBusyError
		noNode      *client.CbtNodeUnavailableError
	)

	code := codes.Internal

	switch {
	case errors.As(err, &outOfRange):
		code = codes.OutOfRange
	case errors.As(err, &unavailable):
		// No CBT data: the client has to make a full backup.
		code = codes.FailedPrecondition
	case errors.As(err, &busy):
		code = codes.Aborted
	case errors.As(err, &noNode), errors.Is(err, lapi.ApiCallRcErr(lc.FailNotConnected)):
		code = codes.Unavailable
	case errors.Is(err, lapi.NotFoundError):
		code = codes.NotFound
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	}

	return status.Errorf(code, "%s failed for %s: %v", method, snapshotID, err)
}

// csiBlockMetadata converts ranges into the block metadata of consecutive
// SnapshotMetadata responses, at most maxResults entries per response. A
// maxResults of 0 or less puts all ranges into one response, so one response
// holds at most one LINSTOR page.
func csiBlockMetadata(ranges []volume.BlockRange, maxResults int32) [][]*csi.BlockMetadata {
	if len(ranges) == 0 {
		return nil
	}

	size := len(ranges)
	if maxResults > 0 {
		size = min(size, int(maxResults))
	}

	var chunks [][]*csi.BlockMetadata

	for part := range slices.Chunk(ranges, size) {
		chunk := make([]*csi.BlockMetadata, len(part))
		for i, r := range part {
			chunk[i] = &csi.BlockMetadata{ByteOffset: r.Offset, SizeBytes: r.Length}
		}

		chunks = append(chunks, chunk)
	}

	return chunks
}
