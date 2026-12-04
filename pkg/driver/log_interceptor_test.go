package driver

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
)

func TestLogInterceptorStripsSecrets(t *testing.T) {
	t.Parallel()

	secrets := map[string]string{"access-key": "AKIAHUNTER2", "secret-key": "hunter2"}

	requests := []any{
		&csi.CreateVolumeRequest{Secrets: secrets},
		&csi.DeleteVolumeRequest{Secrets: secrets},
		&csi.ControllerPublishVolumeRequest{Secrets: secrets},
		&csi.ControllerUnpublishVolumeRequest{Secrets: secrets},
		&csi.ValidateVolumeCapabilitiesRequest{Secrets: secrets},
		&csi.CreateSnapshotRequest{Secrets: secrets},
		&csi.DeleteSnapshotRequest{SnapshotId: "snapshot-1", Secrets: secrets},
		&csi.ListSnapshotsRequest{Secrets: secrets},
		&csi.ControllerExpandVolumeRequest{Secrets: secrets},
		&csi.NodeStageVolumeRequest{Secrets: secrets},
		&csi.NodePublishVolumeRequest{Secrets: secrets},
		&csi.NodeExpandVolumeRequest{Secrets: secrets},
		&csi.CreateVolumeGroupSnapshotRequest{Secrets: secrets},
		&csi.DeleteVolumeGroupSnapshotRequest{Secrets: secrets},
		&csi.GetVolumeGroupSnapshotRequest{Secrets: secrets},
	}

	for _, handlerErr := range []error{nil, errors.New("boom")} {
		var out bytes.Buffer

		logger := logrus.New()
		logger.SetOutput(&out)
		logger.SetLevel(logrus.DebugLevel)

		d := &Driver{log: logrus.NewEntry(logger)}

		for _, req := range requests {
			_, err := d.logInterceptor(t.Context(), req, &grpc.UnaryServerInfo{FullMethod: "/test"},
				func(context.Context, any) (any, error) { return nil, handlerErr })
			assert.Equal(t, handlerErr, err)
		}

		assert.Contains(t, out.String(), "snapshot-1")
		assert.Contains(t, out.String(), "***stripped***")
		assert.NotContains(t, out.String(), "AKIAHUNTER2")
		assert.NotContains(t, out.String(), "hunter2")
	}

	// The requests passed to the handler must stay untouched.
	assert.Equal(t, "hunter2", secrets["secret-key"])
}
