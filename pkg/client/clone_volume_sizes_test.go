package client

import (
	"testing"

	lapi "github.com/LINBIT/golinstor/client"
	"github.com/stretchr/testify/require"

	lc "github.com/piraeusdatastore/linstor-csi/pkg/linstor/highlevelclient"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

func TestCloneVolumeSizesKiBNeedsServerSupport(t *testing.T) {
	src := &volume.Info{DeviceBytes: map[int]int64{0: 10 * KiB, 1: 10 * KiB}}
	vol := &volume.Info{DeviceBytes: map[int]int64{0: 10 * KiB, 1: 20 * KiB}}

	cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{}, CloneVolumeSizes: true}}
	require.Equal(t, []int64{0, 20}, cl.cloneVolumeSizesKiB(vol, src))

	// A server that does not serve volume_sizes gets none, and the volume is grown after the clone.
	cl.client.CloneVolumeSizes = false
	require.Nil(t, cl.cloneVolumeSizesKiB(vol, src))
}
