package highlevelclient_test

import (
	"testing"

	lapi "github.com/LINBIT/golinstor/client"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/piraeusdatastore/linstor-csi/pkg/client/mocks"
	lc "github.com/piraeusdatastore/linstor-csi/pkg/linstor/highlevelclient"
)

func TestEnsureMinimumApiVersionCloneVolumeSizes(t *testing.T) {
	testcases := []struct {
		restApiVersion   string
		wantErr          bool
		cloneVolumeSizes bool
	}{
		// blockstor advertises 1.29.0 and refuses volume_sizes with 501.
		{restApiVersion: "1.29.0"},
		{restApiVersion: "1.29"},
		{restApiVersion: "1.29.1", cloneVolumeSizes: true},
		{restApiVersion: "1.30.0", cloneVolumeSizes: true},
		{restApiVersion: "1.28.9", wantErr: true},
		{restApiVersion: "2.0.0", wantErr: true},
		{restApiVersion: "garbage", wantErr: true},
	}

	for _, tc := range testcases {
		t.Run(tc.restApiVersion, func(t *testing.T) {
			m := mocks.ControllerProvider{}
			m.On("GetVersion", mock.Anything).Return(lapi.ControllerVersion{RestApiVersion: tc.restApiVersion}, nil)

			c := &lc.HighLevelClient{Client: &lapi.Client{Controller: &m}}

			err := c.EnsureMinimumApiVersion(t.Context())
			if tc.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.cloneVolumeSizes, c.CloneVolumeSizes)
		})
	}
}
