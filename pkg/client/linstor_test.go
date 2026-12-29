/*
CSI Driver for Linstor
Copyright © 2018 LINBIT USA, LLC

This program is free software; you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation; either version 2 of the License, or
(at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU General Public License for more details.

You should have received a copy of the GNU General Public License
along with this program; if not, see <http://www.gnu.org/licenses/>.
*/

package client

//go:generate rm -rf mocks
//go:generate go tool mockery

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	lapiconsts "github.com/LINBIT/golinstor"
	lapi "github.com/LINBIT/golinstor/client"
	"github.com/LINBIT/golinstor/devicelayerkind"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/piraeusdatastore/linstor-csi/pkg/client/mocks"
	"github.com/piraeusdatastore/linstor-csi/pkg/linstor"
	lc "github.com/piraeusdatastore/linstor-csi/pkg/linstor/highlevelclient"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

func TestAllocationSizeKiB(t *testing.T) {
	l := &Linstor{}
	tableTests := []struct {
		req    int64
		lim    int64
		fsType string
		out    int64
	}{
		{1024, 0, "", 4 * 1024},
		{4096, 4096, "", 4 * 1024},
		{4097, 0, "", 5 * 1024},
		{10 * 1024, 0, "ext4", 2 * 1024 * 1024},
		{1024 * 1024 * 1024, 0, "ext4", 1024 * 1024 * 1024},
		{10 * 1024, 0, "xfs", 300 * 1024 * 1024},
		{1024 * 1024 * 1024, 0, "xfs", 1024 * 1024 * 1024},
	}

	for _, tt := range tableTests {
		actual, _ := l.AllocationSize(tt.req, tt.lim, tt.fsType)
		assert.Equal(t, tt.out, actual)
	}

	// We'd have to allocate more bytes than the limit since we allocate at KiB
	// Increments.
	_, err := l.AllocationSize(4097, 40, "")
	assert.Error(t, err)
	_, err = l.AllocationSize(4097, 4096, "")
	assert.Error(t, err)
	_, err = l.AllocationSize(10*1024, 1*1024*1024, "ext4")
	assert.Error(t, err)
	_, err = l.AllocationSize(10*1024, 299*1024*1024, "xfs")
	assert.Error(t, err)
}

func TestValidResourceName(t *testing.T) {
	all := "all"
	if err := validResourceName(all); err == nil {
		t.Fatalf("Expected '%s' to be be an invalid keyword", all)
	}

	tooLong := "abcdefghijklmnopqrstuvwyzABCDEFGHIJKLMNOPQRSTUVWXYZ_______" // 49
	if err := validResourceName(tooLong); err == nil {
		t.Fatalf("Expected '%s' to be too long", tooLong)
	}

	utf8rune := "hello🐱kitty"
	if err := validResourceName(utf8rune); err == nil {
		t.Fatalf("Expected '%s' to fail, because of an utf rune", utf8rune)
	}

	invalid := "_-"
	if err := validResourceName(invalid); err == nil {
		t.Fatalf("Expected '%s' to fail, because it is an invalid name", invalid)
	}

	valid := "rck23"
	if err := validResourceName(valid); err != nil {
		t.Fatalf("Expected '%s' to be valid", valid)
	}
}

const ExampleResourceID = "rsc1"

func TestLinstor_Attach(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		m := mocks.ResourceProvider{}

		m.EXPECT().MakeAvailable(mock.Anything, ExampleResourceID, "node-2", lapi.ResourceMakeAvailable{}).Return(nil)
		m.EXPECT().GetVolume(mock.Anything, ExampleResourceID, "node-2", 0).Return(lapi.Volume{DevicePath: "/dev/vol1"}, nil)
		cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: &m}}, log: logrus.WithField("test", t.Name())}

		path, err := cl.Attach(context.Background(), volume.ID{ResourceName: ExampleResourceID}, "node-2", false)
		assert.NoError(t, err)
		assert.Equal(t, "/dev/vol1", path)
		m.AssertExpectations(t)
	})

	t.Run("rwx block", func(t *testing.T) {
		m := mocks.ResourceProvider{}

		m.EXPECT().MakeAvailable(mock.Anything, ExampleResourceID, "node-2", lapi.ResourceMakeAvailable{AutoManageDualPrimary: true}).Return(nil)
		m.EXPECT().GetVolume(mock.Anything, ExampleResourceID, "node-2", 0).Return(lapi.Volume{DevicePath: "/dev/vol1"}, nil)
		cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: &m}}, log: logrus.WithField("test", t.Name())}

		path, err := cl.Attach(context.Background(), volume.ID{ResourceName: ExampleResourceID}, "node-2", true)
		assert.NoError(t, err)
		assert.Equal(t, "/dev/vol1", path)
		m.AssertExpectations(t)
	})
}

func TestLinstor_waitSnapshotResourcesRestored(t *testing.T) {
	t.Parallel()

	restoring := []lapi.Resource{{Name: ExampleResourceID, NodeName: "node-1", Flags: []string{lapiconsts.FlagRestoreFromSnapshot}}}
	restored := []lapi.Resource{{Name: ExampleResourceID, NodeName: "node-1"}}

	t.Run("restore finishes", func(t *testing.T) {
		t.Parallel()

		m := mocks.ResourceProvider{}
		m.EXPECT().GetAll(mock.Anything, ExampleResourceID).Return(restoring, nil).Once()
		m.EXPECT().GetAll(mock.Anything, ExampleResourceID).Return(restored, nil).Once()
		cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: &m}}, log: logrus.WithField("test", t.Name()), pollInterval: time.Millisecond}

		err := cl.waitSnapshotResourcesRestored(context.Background(), ExampleResourceID)
		assert.NoError(t, err)
		m.AssertExpectations(t)
	})

	t.Run("context cancelled", func(t *testing.T) {
		t.Parallel()

		m := mocks.ResourceProvider{}
		m.EXPECT().GetAll(mock.Anything, ExampleResourceID).Return(restoring, nil)
		cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: &m}}, log: logrus.WithField("test", t.Name()), pollInterval: time.Hour}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := cl.waitSnapshotResourcesRestored(ctx, ExampleResourceID)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func TestLinstor_CapacityBytes(t *testing.T) {
	t.Parallel()

	m := mocks.NodeProvider{}

	yes := true
	opts := &lapi.ListOpts{Cached: &yes}
	m.EXPECT().GetStoragePoolView(mock.Anything, []*lapi.ListOpts{opts}).Return([]lapi.StoragePool{
		{
			StoragePoolName: "pool-a",
			NodeName:        "node-1",
			ProviderKind:    lapi.LVM_THIN,
			FreeCapacity:    1,
		},
		{
			StoragePoolName: "pool-a",
			NodeName:        "node-2",
			ProviderKind:    lapi.LVM_THIN,
			FreeCapacity:    2,
		},
		{
			StoragePoolName: "pool-b",
			NodeName:        "node-1",
			ProviderKind:    lapi.ZFS_THIN,
			FreeCapacity:    3,
		},
		{
			StoragePoolName: "pool-b",
			NodeName:        "node-2",
			ProviderKind:    lapi.ZFS_THIN,
			FreeCapacity:    4,
		},
	}, nil)

	m.EXPECT().GetAll(mock.Anything, []*lapi.ListOpts{{Prop: []string{"Aux/topology.kubernetes.io/zone=zone-1"}}}).Return([]lapi.Node{{Name: "node-1"}}, nil)
	m.EXPECT().GetAll(mock.Anything, mock.Anything).Return([]lapi.Node{{Name: "node-1"}, {Name: "node-2"}}, nil)
	m.EXPECT().GetAll(mock.Anything).Return([]lapi.Node{{Name: "node-1"}, {Name: "node-2"}}, nil)

	cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Nodes: &m}, PropertyNamespace: lapiconsts.NamespcAuxiliary}, log: logrus.WithField("test", t.Name())}

	testcases := []struct {
		name             string
		storagePools     []string
		topology         map[string]string
		expectedCapacity int64
	}{
		{
			name:             "all",
			expectedCapacity: (1 + 2 + 3 + 4) * 1024,
		},
		{
			name: "just node-1",
			topology: map[string]string{
				topology.LinstorNodeKey: "node-1",
			},
			expectedCapacity: (1 + 3) * 1024,
		},
		{
			name: "just node-2",
			topology: map[string]string{
				topology.LinstorNodeKey: "node-2",
			},
			expectedCapacity: (2 + 4) * 1024,
		},
		{
			name:             "just pool-a from params",
			storagePools:     []string{"pool-a"},
			expectedCapacity: (1 + 2) * 1024,
		},
		{
			name:             "just pool-b from params",
			storagePools:     []string{"pool-b"},
			expectedCapacity: (3 + 4) * 1024,
		},
		{
			name:             "both pools like all",
			storagePools:     []string{"pool-a", "pool-b"},
			expectedCapacity: (1 + 2 + 3 + 4) * 1024,
		},
		{
			name: "just pool-a from topology",
			topology: map[string]string{
				topology.LinstorStoragePoolKeyPrefix + "pool-a": topology.LinstorStoragePoolValue,
			},
			expectedCapacity: (1 + 2) * 1024,
		},
		{
			name: "just pool-a + node-1 from topology",
			topology: map[string]string{
				topology.LinstorStoragePoolKeyPrefix + "pool-a": topology.LinstorStoragePoolValue,
				topology.LinstorNodeKey:                         "node-1",
			},
			expectedCapacity: 1 * 1024,
		},
		{
			name: "unknown node",
			topology: map[string]string{
				topology.LinstorNodeKey: "node-unknown",
			},
			expectedCapacity: 0,
		},
		{
			name: "aggregate topology",
			topology: map[string]string{
				"topology.kubernetes.io/zone": "zone-1",
			},
			expectedCapacity: (1 + 3) * 1024,
		},
	}

	for i := range testcases {
		testcase := &testcases[i]

		t.Run(testcase.name, func(t *testing.T) {
			cap, err := cl.CapacityBytes(context.Background(), testcase.storagePools, nil, testcase.topology)
			assert.NoError(t, err)
			assert.Equal(t, testcase.expectedCapacity, cap)
		})
	}
}

func TestLinstor_CapacityBytesSharedSpace(t *testing.T) {
	t.Parallel()

	m := mocks.NodeProvider{}

	yes := true
	m.EXPECT().GetStoragePoolView(mock.Anything, []*lapi.ListOpts{{Cached: &yes}}).Return([]lapi.StoragePool{
		{StoragePoolName: "plain-shared-pool", NodeName: "node-1", ProviderKind: lapi.LVM, FreeSpaceMgrName: "plain-space", FreeCapacity: 5, TotalCapacity: 10},
		{StoragePoolName: "plain-shared-pool", NodeName: "node-2", ProviderKind: lapi.LVM, FreeSpaceMgrName: "plain-space", FreeCapacity: 5, TotalCapacity: 10},
		{StoragePoolName: "shared-pool", NodeName: "node-1", ProviderKind: lapi.LVM, FreeSpaceMgrName: "shared-space", FreeCapacity: 5, TotalCapacity: 10},
		{StoragePoolName: "shared-pool", NodeName: "node-2", ProviderKind: lapi.LVM, FreeSpaceMgrName: "shared-space", FreeCapacity: 5, TotalCapacity: 10, Props: map[string]string{lapiconsts.KeyStorPoolMaxOversubscriptionRatio: "1.5"}},
		{StoragePoolName: "local-pool", NodeName: "node-1", ProviderKind: lapi.LVM, FreeSpaceMgrName: "node-1;local-pool", FreeCapacity: 7, TotalCapacity: 8},
		{StoragePoolName: "local-pool", NodeName: "node-2", ProviderKind: lapi.LVM, FreeSpaceMgrName: "node-2;local-pool", FreeCapacity: 7, TotalCapacity: 8},
	}, nil)
	m.EXPECT().GetAll(mock.Anything, mock.Anything).Return([]lapi.Node{{Name: "node-1"}, {Name: "node-2"}}, nil)
	m.EXPECT().GetAll(mock.Anything).Return([]lapi.Node{{Name: "node-1"}, {Name: "node-2"}}, nil)

	volumeIn := func(pool string, sizeKiB int64) []lapi.Volume {
		return []lapi.Volume{{StoragePoolName: pool, LayerDataList: []lapi.VolumeLayer{{Data: &lapi.StorageVolume{UsableSizeKib: sizeKiB}}}}}
	}

	view := []lapi.ResourceWithVolumes{
		{Resource: lapi.Resource{Name: "shared-rsc", NodeName: "node-1"}, Volumes: volumeIn("shared-pool", 4)},
		{Resource: lapi.Resource{Name: "shared-rsc", NodeName: "node-2"}, Volumes: volumeIn("shared-pool", 4)},
		{Resource: lapi.Resource{Name: "local-rsc", NodeName: "node-1"}, Volumes: volumeIn("local-pool", 3)},
		{Resource: lapi.Resource{Name: "local-rsc", NodeName: "node-2"}, Volumes: volumeIn("local-pool", 3)},
	}

	r := mocks.ResourceProvider{}
	r.EXPECT().GetResourceView(mock.Anything, []*lapi.ListOpts{{Node: []string{"node-1", "node-2"}, StoragePool: []string{"shared-pool"}}}).Return(view, nil)
	r.EXPECT().GetResourceView(mock.Anything, []*lapi.ListOpts{{Node: []string{"node-1"}, StoragePool: []string{"local-pool"}}}).Return(view, nil)
	r.EXPECT().GetResourceView(mock.Anything, []*lapi.ListOpts{{Node: []string{"node-2"}, StoragePool: []string{"local-pool"}}}).Return(view, nil)

	cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Nodes: &m, Resources: &r}, PropertyNamespace: lapiconsts.NamespcAuxiliary}, log: logrus.WithField("test", t.Name())}

	overProvision := func(f float64) *float64 { return &f }

	testcases := []struct {
		name             string
		storagePools     []string
		overProvision    *float64
		topology         map[string]string
		expectedCapacity int64
	}{
		{
			name:             "shared space counted once",
			storagePools:     []string{"plain-shared-pool"},
			expectedCapacity: 5 * 1024,
		},
		{
			name:             "shared space ratio set on another node",
			storagePools:     []string{"shared-pool"},
			topology:         map[string]string{topology.LinstorNodeKey: "node-1"},
			expectedCapacity: (10*1.5 - 4) * 1024,
		},
		{
			name:             "shared space with more restrictive driver ratio",
			storagePools:     []string{"shared-pool"},
			overProvision:    overProvision(1.2),
			expectedCapacity: (10*1.2 - 4) * 1024,
		},
		{
			name:             "local replicas reserve capacity on each node",
			storagePools:     []string{"local-pool"},
			overProvision:    overProvision(1),
			expectedCapacity: 2 * (8 - 3) * 1024,
		},
	}

	for i := range testcases {
		testcase := &testcases[i]

		t.Run(testcase.name, func(t *testing.T) {
			cap, err := cl.CapacityBytes(context.Background(), testcase.storagePools, testcase.overProvision, testcase.topology)
			assert.NoError(t, err)
			assert.Equal(t, testcase.expectedCapacity, cap)
		})
	}
}

func TestLinstor_CapacityBytesMissingKey(t *testing.T) {
	t.Parallel()

	nodeA := lapi.Node{Name: "node-a", Props: map[string]string{"Aux/lun": "yes"}}
	nodeB := lapi.Node{Name: "node-b", Props: map[string]string{"Aux/lun": "yes"}}
	nodeC := lapi.Node{Name: "node-c"}

	m := mocks.NodeProvider{}

	yes := true
	m.EXPECT().GetStoragePoolView(mock.Anything, []*lapi.ListOpts{{Cached: &yes}}).Return([]lapi.StoragePool{
		{StoragePoolName: "pool-fc", NodeName: "node-a", ProviderKind: lapi.LVM, FreeSpaceMgrName: "fc-space", FreeCapacity: 5},
		{StoragePoolName: "pool-fc", NodeName: "node-b", ProviderKind: lapi.LVM, FreeSpaceMgrName: "fc-space", FreeCapacity: 5},
	}, nil)
	m.EXPECT().GetAll(mock.Anything, []*lapi.ListOpts{{}}).Return([]lapi.Node{nodeA, nodeB, nodeC}, nil)
	m.EXPECT().GetAll(mock.Anything, []*lapi.ListOpts{{Prop: []string{"Aux/lun=yes"}}}).Return([]lapi.Node{nodeA, nodeB}, nil)
	m.EXPECT().GetAll(mock.Anything).Return([]lapi.Node{nodeA, nodeB, nodeC}, nil)

	cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Nodes: &m}, PropertyNamespace: lapiconsts.NamespcAuxiliary}, log: logrus.WithField("test", t.Name())}

	cap, err := cl.CapacityBytes(context.Background(), []string{"pool-fc"}, nil, map[string]string{"lun": "yes"})
	assert.NoError(t, err)
	assert.Equal(t, int64(5*1024), cap)

	cap, err = cl.CapacityBytes(context.Background(), []string{"pool-fc"}, nil, map[string]string{}, "lun")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), cap)
}

func TestLinstor_OnlySharedStoragePools(t *testing.T) {
	t.Parallel()

	view := []lapi.StoragePool{
		{StoragePoolName: "shared-pool", NodeName: "node-1", FreeSpaceMgrName: "shared-space"},
		{StoragePoolName: "shared-pool", NodeName: "node-2", FreeSpaceMgrName: "shared-space"},
		{StoragePoolName: "local-pool", NodeName: "node-1", FreeSpaceMgrName: "node-1;local-pool"},
		{StoragePoolName: "local-pool", NodeName: "node-2", FreeSpaceMgrName: "node-2;local-pool"},
	}

	testcases := []struct {
		name           string
		pools          []string
		expectedShared bool
		expectedError  string
	}{
		{
			name: "no pools selected",
		},
		{
			name:           "shared pool",
			pools:          []string{"shared-pool"},
			expectedShared: true,
		},
		{
			name:  "non-shared pool",
			pools: []string{"local-pool"},
		},
		{
			name:  "mixed pools",
			pools: []string{"shared-pool", "local-pool"},
		},
		{
			name:          "pool not found on any node",
			pools:         []string{"shared-pool", "missing-pool"},
			expectedError: "storage pool(s) missing-pool not found on any node",
		},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			t.Parallel()

			m := mocks.NodeProvider{}

			// Without a pool selection the result is known without fetching the view.
			if len(testcase.pools) > 0 {
				yes := true
				m.EXPECT().GetStoragePoolView(mock.Anything, []*lapi.ListOpts{{Cached: &yes}}).Return(view, nil)
			}

			cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Nodes: &m}}, log: logrus.WithField("test", t.Name())}

			shared, err := cl.OnlySharedStoragePools(context.Background(), testcase.pools)
			if testcase.expectedError != "" {
				assert.EqualError(t, err, testcase.expectedError)
			} else {
				assert.NoError(t, err)
			}

			assert.Equal(t, testcase.expectedShared, shared)
			m.AssertExpectations(t)
		})
	}
}

func TestLinstor_VolumeInfoSharedStorageSafe(t *testing.T) {
	t.Parallel()

	testcases := []struct {
		name   string
		layers []lapi.ResourceDefinitionLayer
		safe   bool
	}{
		{
			name:   "storage only",
			layers: []lapi.ResourceDefinitionLayer{{Type: devicelayerkind.Storage}},
			safe:   true,
		},
		{
			// dm-crypt is a stateless per-sector transform, as safe as the bare LV.
			name:   "luks over storage",
			layers: []lapi.ResourceDefinitionLayer{{Type: devicelayerkind.Luks}, {Type: devicelayerkind.Storage}},
			safe:   true,
		},
		{
			name:   "drbd over storage",
			layers: []lapi.ResourceDefinitionLayer{{Type: devicelayerkind.Drbd}, {Type: devicelayerkind.Storage}},
		},
		{
			// A cache keeps dirty or stale blocks on the local cache device.
			name:   "cache over storage",
			layers: []lapi.ResourceDefinitionLayer{{Type: devicelayerkind.Cache}, {Type: devicelayerkind.Storage}},
		},
		{
			name: "unknown layer stack",
		},
	}

	for _, testcase := range testcases {
		t.Run(testcase.name, func(t *testing.T) {
			t.Parallel()

			vnr := int32(0)
			cl := Linstor{}

			info := cl.volumeInfoFromResourceDefinition(volume.ID{ResourceName: ExampleResourceID}, lapi.ResourceDefinitionWithVolumeDefinition{
				ResourceDefinition: lapi.ResourceDefinition{Name: ExampleResourceID, LayerData: testcase.layers},
				VolumeDefinitions:  []lapi.VolumeDefinition{{VolumeNumber: &vnr, SizeKib: 1024}},
			})
			require.NotNil(t, info)
			assert.Equal(t, testcase.safe, info.SharedStorageSafe)
		})
	}
}

func TestLinstor_SortByPreferred(t *testing.T) {
	t.Parallel()

	m := &mocks.NodeProvider{}
	m.EXPECT().GetAll(mock.Anything, []*lapi.ListOpts{{Prop: []string{"Aux/zone=1"}}}).Return([]lapi.Node{{Name: "node-b"}, {Name: "node-c"}}, nil)
	m.EXPECT().GetAll(mock.Anything, []*lapi.ListOpts{{}}).Return([]lapi.Node{
		{Name: "node-a"},
		{Name: "node-b", Props: map[string]string{"Aux/zone": "1"}},
		{Name: "node-c", Props: map[string]string{"Aux/zone": "1"}},
		{Name: "node-d"},
	}, nil)

	cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Nodes: m}, PropertyNamespace: lapiconsts.NamespcAuxiliary}, log: logrus.WithField("test", t.Name())}

	testcases := []struct {
		name              string
		nodes             []string
		policy            volume.RemoteAccessPolicy
		preferredTopology []*csi.Topology
		assertion         func(t *testing.T, actual []string)
	}{
		{
			name:              "no-preferred",
			nodes:             []string{"node-a", "node-b", "node-c"},
			preferredTopology: nil,
			assertion: func(t *testing.T, actual []string) {
				assert.ElementsMatch(t, []string{"node-a", "node-c", "node-b"}, actual)
			},
		},
		{
			name:              "one-preferred",
			nodes:             []string{"node-a", "node-b", "node-c"},
			policy:            volume.RemoteAccessPolicyLocalOnly,
			preferredTopology: []*csi.Topology{{Segments: map[string]string{topology.LinstorNodeKey: "node-c"}}},
			assertion: func(t *testing.T, actual []string) {
				assert.Equal(t, []string{"node-c", "node-a", "node-b"}, actual)
			},
		},
		{
			name:  "all-have-preference",
			nodes: []string{"node-a", "node-b", "node-c"},
			preferredTopology: []*csi.Topology{
				{Segments: map[string]string{topology.LinstorNodeKey: "node-c"}},
				{Segments: map[string]string{topology.LinstorNodeKey: "node-b"}},
				{Segments: map[string]string{topology.LinstorNodeKey: "node-a"}},
			},
			assertion: func(t *testing.T, actual []string) {
				assert.Equal(t, []string{"node-c", "node-b", "node-a"}, actual)
			},
		},
		{
			name:              "preference-with-remote-policy",
			nodes:             []string{"node-a", "node-b", "node-c"},
			policy:            []volume.RemoteAccessPolicyRule{{FromSame: []string{"zone"}}},
			preferredTopology: []*csi.Topology{{Segments: map[string]string{topology.LinstorNodeKey: "node-c", "zone": "1"}}},
			assertion: func(t *testing.T, actual []string) {
				assert.Equal(t, []string{"node-c", "node-b", "node-a"}, actual)
			},
		},
		{
			name:              "preference-without-remote-policy-key",
			nodes:             []string{"node-b", "node-c", "node-d", "node-a"},
			policy:            []volume.RemoteAccessPolicyRule{{FromSame: []string{"zone"}}},
			preferredTopology: []*csi.Topology{{Segments: map[string]string{topology.LinstorNodeKey: "node-a"}}},
			assertion: func(t *testing.T, actual []string) {
				assert.Equal(t, []string{"node-a", "node-d", "node-b", "node-c"}, actual)
			},
		},
	}

	for i := range testcases {
		tcase := &testcases[i]
		t.Run(tcase.name, func(t *testing.T) {
			actual, err := cl.SortByPreferred(context.Background(), tcase.nodes, tcase.policy, tcase.preferredTopology)
			assert.NoError(t, err)
			tcase.assertion(t, actual)
		})
	}
}

func TestLinstor_GetVolumeHealth(t *testing.T) {
	tcases := []struct {
		name          string
		response      []byte
		expectedIssue *volume.HealthIssue
	}{
		{
			// All resource connected and up to date - all diskful, none are published
			name:          "pvc-080c4024-9f03-4d71-909f-be4aa58e64ff",
			response:      []byte(`[{"name":"pvc-080c4024-9f03-4d71-909f-be4aa58e64ff","node_name":"node-0","props":{"StorPoolName":"worker-pool"},"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"device_path":"/dev/linstor-vg/pvc-080c4024-9f03-4d71-909f-be4aa58e64ff_00000","allocated_size_kib":507758,"usable_size_kib":8392704,"disk_state":"[]"}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7004,"transport_type":"IP","secret":"0iTx8wUc7WfRFZ9f5clx","down":false},"node_id":2,"peer_slots":7,"al_stripes":1,"al_size":32,"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1004},"device_path":"/dev/drbd1004","backing_device":"/dev/linstor-vg/pvc-080c4024-9f03-4d71-909f-be4aa58e64ff_00000","allocated_size_kib":8390440,"usable_size_kib":8388608}],"connections":{"node-2":{"connected":true,"message":"Connected"},"node-1":{"connected":true,"message":"Connected"}},"promotion_score":10103,"may_promote":false}},"state":{"in_use":false},"uuid":"0c9c79f1-0c7d-44d6-9113-18f1f8da2f36","create_timestamp":1650958143619},{"name":"pvc-080c4024-9f03-4d71-909f-be4aa58e64ff","node_name":"node-1","props":{"StorPoolName":"worker-pool"},"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"device_path":"/dev/linstor-vg/pvc-080c4024-9f03-4d71-909f-be4aa58e64ff_00000","allocated_size_kib":507758,"usable_size_kib":8392704,"disk_state":"[]"}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7004,"transport_type":"IP","secret":"0iTx8wUc7WfRFZ9f5clx","down":false},"node_id":1,"peer_slots":7,"al_stripes":1,"al_size":32,"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1004},"device_path":"/dev/drbd1004","backing_device":"/dev/linstor-vg/pvc-080c4024-9f03-4d71-909f-be4aa58e64ff_00000","allocated_size_kib":8390440,"usable_size_kib":8388608}],"connections":{"node-2":{"connected":true,"message":"Connected"},"node-0":{"connected":true,"message":"Connected"}},"promotion_score":10103,"may_promote":false}},"state":{"in_use":true},"uuid":"75a226de-172e-4464-ab1c-e1ad22ae8929","create_timestamp":1650958145216},{"name":"pvc-080c4024-9f03-4d71-909f-be4aa58e64ff","node_name":"node-2","props":{"StorPoolName":"worker-pool"},"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"device_path":"/dev/linstor-vg/pvc-080c4024-9f03-4d71-909f-be4aa58e64ff_00000","allocated_size_kib":507758,"usable_size_kib":8392704,"disk_state":"[]"}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7004,"transport_type":"IP","secret":"0iTx8wUc7WfRFZ9f5clx","down":false},"node_id":0,"peer_slots":7,"al_stripes":1,"al_size":32,"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1004},"device_path":"/dev/drbd1004","backing_device":"/dev/linstor-vg/pvc-080c4024-9f03-4d71-909f-be4aa58e64ff_00000","allocated_size_kib":8390440,"usable_size_kib":8388608}],"connections":{"node-0":{"connected":true,"message":"Connected"},"node-1":{"connected":true,"message":"Connected"}},"promotion_score":10103,"may_promote":false}},"state":{"in_use":false},"uuid":"3939463f-2c72-4918-b485-53d44ca4337d","create_timestamp":1650958142041}]`),
			expectedIssue: nil,
		},
		{
			// No deployed resource - the volume is inaccessible
			name:     "no-replica",
			response: []byte(`[]`),
			expectedIssue: &volume.HealthIssue{
				Status:  volume.HealthStatusInaccessible,
				Reason:  "NoReplicas",
				Message: "The volume has no deployed replica",
			},
		},
		{
			// One resource disconnected, one tie-breaker diskless - none are published
			name:     "res1",
			response: []byte(`[{"name":"res1","node_name":"node-0","props":{"StorPoolName":"master-pool"},"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"device_path":"/dev/linstor-vg/res1_00000","allocated_size_kib":421,"usable_size_kib":1052672,"disk_state":"[]"}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7006,"transport_type":"IP","secret":"cADS/SmRP49riL4Ge+zf","down":false},"node_id":0,"peer_slots":7,"al_stripes":1,"al_size":32,"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1006},"device_path":"/dev/drbd1006","backing_device":"/dev/linstor-vg/res1_00000","allocated_size_kib":1048840,"usable_size_kib":1048576}],"connections":{"node-1":{"connected":false,"message":"Connecting"},"node-2":{"connected":true,"message":"Connected"}},"promotion_score":10101,"may_promote":true}},"state":{"in_use":false},"uuid":"0b6003e6-c973-40ca-b1fd-46039f79c238","create_timestamp":1655106116603},{"name":"res1","node_name":"node-1","props":{"StorPoolName":"master-pool"},"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"device_path":"/dev/linstor-vg/res1_00000","allocated_size_kib":421,"usable_size_kib":1052672,"disk_state":"[]"}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7006,"transport_type":"IP","secret":"cADS/SmRP49riL4Ge+zf","down":false},"node_id":1,"peer_slots":7,"al_stripes":1,"al_size":32,"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1006},"device_path":"/dev/drbd1006","backing_device":"/dev/linstor-vg/res1_00000","allocated_size_kib":1048840,"usable_size_kib":1048576}],"connections":{"node-2":{"connected":false,"message":"StandAlone"},"node-0":{"connected":false,"message":"StandAlone"}},"promotion_score":0,"may_promote":false}},"state":{"in_use":false},"uuid":"787cd251-0e6f-4135-8a41-3bf6292d4853","create_timestamp":1655106118277},{"name":"res1","node_name":"node-2","props":{"StorPoolName":"DfltDisklessStorPool"},"flags":["DISKLESS","DRBD_DISKLESS","TIE_BREAKER"],"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"allocated_size_kib":0,"usable_size_kib":1048576}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7006,"transport_type":"IP","secret":"cADS/SmRP49riL4Ge+zf","down":false},"node_id":2,"peer_slots":7,"al_stripes":1,"al_size":32,"flags":["DISKLESS","INITIALIZED"],"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1006},"device_path":"/dev/drbd1006","allocated_size_kib":-1,"usable_size_kib":1048576}],"connections":{"node-1":{"connected":false,"message":"Connecting"},"node-0":{"connected":true,"message":"Connected"}},"promotion_score":1,"may_promote":true}},"state":{"in_use":false},"uuid":"b3aae5c4-64d9-4d24-a1ba-a306b21d53a8","create_timestamp":1655106114421}]`),
			expectedIssue: &volume.HealthIssue{
				Status:  volume.HealthStatusDegraded,
				Reason:  "UnhealthyReplicas",
				Message: "Degraded replicas on: node-1",
			},
		},
		{
			// Diskful storage backend + in-use diskless attachment - healthy
			name:          "pvc-manual-diskless",
			response:      []byte(`[{"name":"pvc-manual-diskless","node_name":"storage-0","props":{"StorPoolName":"data-pool"},"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"device_path":"/dev/data-vg/pvc-manual-diskless_00000","allocated_size_kib":421,"usable_size_kib":1052672,"disk_state":"[]"}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7011,"transport_type":"IP","secret":"secret","down":false},"node_id":0,"peer_slots":7,"al_stripes":1,"al_size":32,"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1011},"device_path":"/dev/drbd1011","backing_device":"/dev/data-vg/pvc-manual-diskless_00000","allocated_size_kib":1048840,"usable_size_kib":1048576}],"connections":{"compute-0":{"connected":true,"message":"Connected"}},"promotion_score":10101,"may_promote":true}},"state":{"in_use":false},"uuid":"00000000-0000-0000-0000-000000000003","create_timestamp":1655106116603,"volumes":[{"volume_number":0}]},{"name":"pvc-manual-diskless","node_name":"compute-0","props":{"StorPoolName":"DfltDisklessStorPool"},"flags":["DISKLESS","DRBD_DISKLESS"],"layer_object":{"children":[{"type":"STORAGE","storage":{"storage_volumes":[{"volume_number":0,"allocated_size_kib":0,"usable_size_kib":1048576}]}}],"type":"DRBD","drbd":{"drbd_resource_definition":{"peer_slots":7,"al_stripes":1,"al_stripe_size_kib":32,"port":7011,"transport_type":"IP","secret":"secret","down":false},"node_id":1,"peer_slots":7,"al_stripes":1,"al_size":32,"flags":["DISKLESS","INITIALIZED"],"drbd_volumes":[{"drbd_volume_definition":{"volume_number":0,"minor_number":1011},"device_path":"/dev/drbd1011","allocated_size_kib":-1,"usable_size_kib":1048576}],"connections":{"storage-0":{"connected":true,"message":"Connected"}},"promotion_score":10101,"may_promote":true}},"state":{"in_use":true},"uuid":"00000000-0000-0000-0000-000000000004","create_timestamp":1655106118277,"volumes":[{"volume_number":0,"provider_kind":"DISKLESS"}]}]`),
			expectedIssue: nil,
		},
		{
			// No resource can be promoted - the volume is inaccessible
			name:     "res-all-abnormal",
			response: []byte(`[{"name":"res-all-abnormal","node_name":"node-a","layer_object":{"type":"DRBD","drbd":{"promotion_score":0,"may_promote":false}},"state":{"in_use":false}},{"name":"res-all-abnormal","node_name":"node-b","layer_object":{"type":"DRBD","drbd":{"promotion_score":0,"may_promote":false}},"state":{"in_use":false}}]`),
			expectedIssue: &volume.HealthIssue{
				Status:  volume.HealthStatusInaccessible,
				Reason:  "NoHealthyReplicas",
				Message: "All deployed replicas have issues: node-a, node-b",
			},
		},
	}

	for i := range tcases {
		tcase := &tcases[i]

		t.Run(tcase.name, func(t *testing.T) {
			var parsedResponse []lapi.ResourceWithVolumes

			err := json.Unmarshal(tcase.response, &parsedResponse)
			assert.NoError(t, err)

			r := &mocks.ResourceProvider{}
			r.EXPECT().GetResourceView(mock.Anything, []*lapi.ListOpts{{Resource: []string{tcase.name}}}).Return(parsedResponse, nil)
			cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: r}}, log: logrus.WithField("test", t.Name())}

			actualIssue, err := cl.GetVolumeHealthIssue(context.Background(), volume.ID{ResourceName: tcase.name, VolumeNumber: 0})
			assert.NoError(t, err)
			r.AssertExpectations(t)
			assert.Equal(t, tcase.expectedIssue, actualIssue)
		})
	}
}

func TestGetSnapshotRemoteAndReadiness(t *testing.T) {
	t.Parallel()

	tcases := []struct {
		snapshot       *lapi.Snapshot
		expectedRemote string
		expectedReady  bool
	}{
		{
			snapshot: &lapi.Snapshot{
				Name:                    "local-snapshot-not-ready",
				SnapshotDefinitionProps: map[string]string{"sample": "stuff"},
			},
			expectedRemote: "",
			expectedReady:  false,
		},
		{
			snapshot: &lapi.Snapshot{
				Name:  "local-snapshot-ready",
				Flags: []string{lapiconsts.FlagSuccessful},
			},
			expectedRemote: "",
			expectedReady:  true,
		},
		{
			snapshot: &lapi.Snapshot{
				Name: "remote-snapshot-upload-not-ready",
				SnapshotDefinitionProps: map[string]string{
					lapiconsts.NamespcBackupShipping + "/Source/remote1/BackupTargetRemote":   "remote1",
					lapiconsts.NamespcBackupShipping + "/Source/remote1/BackupStartTimestamp": "1765525033750",
					lapiconsts.NamespcBackupShipping + "/Source/remote1/ShippingStatus":       "Upload",
				},
			},
			expectedRemote: "remote1",
			expectedReady:  false,
		},
		{
			snapshot: &lapi.Snapshot{
				Name: "remote-snapshot-upload-ready",
				SnapshotDefinitionProps: map[string]string{
					lapiconsts.NamespcBackupShipping + "/Source/remote1/BackupTargetRemote":   "remote1",
					lapiconsts.NamespcBackupShipping + "/Source/remote1/BackupStartTimestamp": "1765525033750",
					lapiconsts.NamespcBackupShipping + "/Source/remote1/ShippingStatus":       "Success",
				},
			},
			expectedRemote: "remote1",
			expectedReady:  true,
		},
		{
			snapshot: &lapi.Snapshot{
				Name: "remote-snapshot-upload-multiple-remotes",
				SnapshotDefinitionProps: map[string]string{
					lapiconsts.NamespcBackupShipping + "/Source/remote1/BackupTargetRemote":   "remote1",
					lapiconsts.NamespcBackupShipping + "/Source/remote1/BackupStartTimestamp": "1765525033750",
					lapiconsts.NamespcBackupShipping + "/Source/remote1/ShippingStatus":       "Upload",
					lapiconsts.NamespcBackupShipping + "/Source/remote2/BackupTargetRemote":   "remote2",
					lapiconsts.NamespcBackupShipping + "/Source/remote2/BackupStartTimestamp": "1765525033749",
					lapiconsts.NamespcBackupShipping + "/Source/remote2/ShippingStatus":       "Success",
				},
			},
			expectedRemote: "remote2",
			expectedReady:  true,
		},
		{
			snapshot: &lapi.Snapshot{
				Name: "remote-snapshot-download-not-ready",
				SnapshotDefinitionProps: map[string]string{
					lapiconsts.NamespcBackupShipping + "/Target/BackupSrcRemote": "remote3",
					lapiconsts.NamespcBackupShipping + "/Target/ShippingStatus":  "Download",
				},
			},
			expectedRemote: "remote3",
			expectedReady:  false,
		},
		{
			snapshot: &lapi.Snapshot{
				Name: "remote-snapshot-download-ready",
				SnapshotDefinitionProps: map[string]string{
					lapiconsts.NamespcBackupShipping + "/Target/BackupSrcRemote": "remote3",
					lapiconsts.NamespcBackupShipping + "/Target/ShippingStatus":  "Success",
				},
			},
			expectedRemote: "remote3",
			expectedReady:  true,
		},
	}

	for i := range tcases {
		tcase := &tcases[i]

		t.Run(tcase.snapshot.Name, func(t *testing.T) {
			t.Parallel()

			remote, ready, err := GetSnapshotRemoteAndReadiness(tcase.snapshot)
			assert.NoError(t, err)
			assert.Equal(t, tcase.expectedRemote, remote)
			assert.Equal(t, tcase.expectedReady, ready)
		})
	}
}

// backup is a small helper to build a completed lapi.Backup with the fields the
// chain logic cares about. finished is minutes since an arbitrary epoch.
func backup(id, rsc, basedOn string, finishedMin int) lapi.Backup {
	ts := time.Date(2026, 1, 1, 0, finishedMin, 0, 0, time.UTC)

	return lapi.Backup{
		Id:                id,
		OriginRsc:         rsc,
		BasedOnId:         basedOn,
		Success:           true,
		FinishedTimestamp: &lapi.TimeStampMs{Time: ts},
	}
}

func TestReferencedBackupIDs(t *testing.T) {
	t.Parallel()

	const rsc = "pvc-1"

	// full <- inc1 <- inc2. based_on_id carries a ".meta" suffix the id does not.
	full := backup("pvc-1_back_001^snapA", rsc, "", 0)
	inc1 := backup("pvc-1_back_002^snapB", rsc, "pvc-1_back_001^snapA.meta", 1)
	inc2 := backup("pvc-1_back_003^snapC", rsc, "pvc-1_back_002^snapB.meta", 2)

	byID := map[string]lapi.Backup{full.Id: full, inc1.Id: inc1, inc2.Id: inc2}

	referenced := referencedBackupIDs(byID)

	assert.True(t, referenced[full.Id], "full is the base of inc1, must be referenced")
	assert.True(t, referenced[inc1.Id], "inc1 is the base of inc2, must be referenced")
	assert.False(t, referenced[inc2.Id], "inc2 is the leaf, must not be referenced")
	assert.Len(t, referenced, 2)
}

func TestReferencedBackupIDs_FullOnly(t *testing.T) {
	t.Parallel()

	full := backup("pvc-1_back_001^snapA", "pvc-1", "", 0)
	referenced := referencedBackupIDs(map[string]lapi.Backup{full.Id: full})

	assert.Empty(t, referenced, "a lone full backup references nothing")
}

func TestIncrementChainLength(t *testing.T) {
	t.Parallel()

	const rsc = "pvc-1"

	full := backup("pvc-1_back_001^snapA", rsc, "", 0)
	inc1 := backup("pvc-1_back_002^snapB", rsc, "pvc-1_back_001^snapA.meta", 5)
	inc2 := backup("pvc-1_back_003^snapC", rsc, "pvc-1_back_002^snapB.meta", 10)

	cases := []struct {
		name           string
		byID           map[string]lapi.Backup
		wantIncrements int
		wantFull       bool
	}{
		{
			name:           "empty",
			byID:           map[string]lapi.Backup{},
			wantIncrements: 0,
			wantFull:       false,
		},
		{
			name:           "full only",
			byID:           map[string]lapi.Backup{full.Id: full},
			wantIncrements: 0,
			wantFull:       true,
		},
		{
			name:           "full + 1 increment",
			byID:           map[string]lapi.Backup{full.Id: full, inc1.Id: inc1},
			wantIncrements: 1,
			wantFull:       true,
		},
		{
			name:           "full + 2 increments",
			byID:           map[string]lapi.Backup{full.Id: full, inc1.Id: inc1, inc2.Id: inc2},
			wantIncrements: 2,
			wantFull:       true,
		},
		{
			name:           "other resource ignored",
			byID:           map[string]lapi.Backup{full.Id: full, "other": backup("other_back_001^x", "pvc-2", "", 99)},
			wantIncrements: 0,
			wantFull:       true,
		},
		{
			name: "in-progress backup ignored as leaf",
			byID: map[string]lapi.Backup{
				full.Id: full,
				inc1.Id: inc1,
				// A newer but not-yet-successful incremental must not be counted.
				"pvc-1_back_999^snapInflight": func() lapi.Backup {
					b := backup("pvc-1_back_999^snapInflight", rsc, "pvc-1_back_002^snapB.meta", 60)
					b.Success = false
					b.Shipping = true

					return b
				}(),
			},
			wantIncrements: 1,
			wantFull:       true,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			increments, fullStart := incrementChainLength(tt.byID, rsc)
			assert.Equal(t, tt.wantIncrements, increments)
			assert.Equal(t, tt.wantFull, !fullStart.IsZero(), "full start time present")

			if tt.wantFull {
				assert.Equal(t, full.FinishedTimestamp.Time, fullStart)
			}
		})
	}
}

// TestLinstorSnapshotToCSIConsistencyGroup: a snapshot is flagged as a group only when a volume definition
// carries the CG tag, so a multi-volume NFS/RWX export is not mistaken for one.
func TestLinstorSnapshotToCSIConsistencyGroup(t *testing.T) {
	makeSnap := func(vds ...lapi.SnapshotVolumeDefinition) *lapi.Snapshot {
		return &lapi.Snapshot{
			Name:              "snap",
			ResourceName:      "res",
			Flags:             []string{"SUCCESSFUL"},
			VolumeDefinitions: vds,
			Snapshots:         []lapi.SnapshotNode{{CreateTimestamp: &lapi.TimeStampMs{}}},
		}
	}

	tagged := func(vnr int32, csiName string) lapi.SnapshotVolumeDefinition {
		return lapi.SnapshotVolumeDefinition{
			VolumeNumber:          vnr,
			SizeKib:               1024,
			VolumeDefinitionProps: map[string]string{linstor.PropertyCSIVolumeName: csiName},
		}
	}

	untagged := func(vnr int32) lapi.SnapshotVolumeDefinition {
		return lapi.SnapshotVolumeDefinition{
			VolumeNumber:          vnr,
			SizeKib:               1024,
			VolumeDefinitionProps: map[string]string{"FileSystem/Type": "ext4"},
		}
	}

	sized := func(vd lapi.SnapshotVolumeDefinition, sizeKib uint64) lapi.SnapshotVolumeDefinition {
		vd.SizeKib = sizeKib
		return vd
	}

	cases := []struct {
		name string
		snap *lapi.Snapshot
		want []*volume.Snapshot
	}{
		{"multi-member consistency group", makeSnap(tagged(0, "pvc-a"), tagged(1, "pvc-b")), []*volume.Snapshot{
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 0,
				},
				SizeBytes:              1024 * 1024,
				ReadyToUse:             true,
				PartOfConsistencyGroup: true,
			},
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 1,
				},
				SizeBytes:              1024 * 1024,
				ReadyToUse:             true,
				PartOfConsistencyGroup: true,
			},
		}},
		{"consistency group members of different sizes", makeSnap(sized(tagged(0, "pvc-root"), 10*1024*1024), sized(tagged(1, "pvc-data"), 5*1024*1024)), []*volume.Snapshot{
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 0,
				},
				SizeBytes:              10 * 1024 * 1024 * 1024,
				ReadyToUse:             true,
				PartOfConsistencyGroup: true,
			},
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 1,
				},
				SizeBytes:              5 * 1024 * 1024 * 1024,
				ReadyToUse:             true,
				PartOfConsistencyGroup: true,
			},
		}},
		{"single-member consistency group", makeSnap(tagged(0, "pvc-a")), []*volume.Snapshot{
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 0,
				},
				SizeBytes:              1024 * 1024,
				ReadyToUse:             true,
				PartOfConsistencyGroup: true,
			},
		}},
		{"nfs export: multiple untagged volumes", makeSnap(untagged(0), untagged(1)), []*volume.Snapshot{
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 0,
				},
				SizeBytes:  1024 * 1024,
				ReadyToUse: true,
			},
		}},
		{"plain single volume", makeSnap(untagged(0)), []*volume.Snapshot{
			{
				SnapshotId: volume.SnapshotId{
					SnapshotName: "snap",
					SourceName:   "res",
					VolumeNumber: 0,
				},
				SizeBytes:  1024 * 1024,
				ReadyToUse: true,
			},
		}},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			snaps, err := linstorSnapshotToCSISnapshots(tt.snap)
			assert.NoError(t, err)
			assert.Equal(t, tt.want, snaps)
		})
	}
}

// TestReconcileResourceDefinitionRGConflict: reconciling an existing resource definition against a different
// resource group fails with ResourceGroupConflictError, while a matching group succeeds.
func TestReconcileResourceDefinitionRGConflict(t *testing.T) {
	t.Parallel()

	const rdName = "cg-shared"

	cases := []struct {
		name         string
		existingRG   string
		wantedRG     string
		wantConflict bool
	}{
		{"matching resource group", "sc-abc", "sc-abc", false},
		{"conflicting resource group", "sc-abc", "sc-def", true},
	}

	for i := range cases {
		tc := &cases[i]

		t.Run(tc.name, func(t *testing.T) {
			rd := &mocks.ResourceDefinitionProvider{}
			rd.EXPECT().Get(mock.Anything, rdName).
				Return(lapi.ResourceDefinition{Name: rdName, ResourceGroupName: tc.existingRG}, nil)

			cl := &Linstor{
				client: &lc.HighLevelClient{Client: &lapi.Client{ResourceDefinitions: rd}},
				log:    logrus.WithField("test", t.Name()),
			}

			_, err := cl.reconcileResourceDefinition(context.Background(), rdName, tc.wantedRG)

			var conflict *ResourceGroupConflictError
			if tc.wantConflict {
				assert.ErrorAs(t, err, &conflict)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestReconcileInheritedProperties(t *testing.T) {
	const (
		auxRBPS  = "Aux/qos.linbit.com/rbps"
		auxWBPS  = "Aux/qos.linbit.com/wbps"
		auxRIOPS = "Aux/qos.linbit.com/riops"
		auxWIOPS = "Aux/qos.linbit.com/wiops"
		fsType   = "FileSystem/Type"
		fsMkfs   = "FileSystem/MkfsParams"
		// The CBT records of the source's snapshots.
		cbtRecords = "Aux/csi-cbt"
	)

	testcases := []struct {
		name          string
		fsType        string
		requested     map[string]string
		expectedModif lapi.GenericPropsModify
	}{
		{
			name:      "no limits requested drops all limits",
			fsType:    "ext4",
			requested: map[string]string{"DrbdOptions/auto-promote": "no"},
			expectedModif: lapi.GenericPropsModify{
				DeleteNamespaces: []string{cbtRecords},
				OverrideProps:    map[string]string{"DrbdOptions/auto-promote": "no"},
				DeleteProps:      []string{auxRBPS, auxWBPS, auxRIOPS, auxWIOPS},
			},
		},
		{
			name:      "requested limits are overridden, others are dropped",
			fsType:    "ext4",
			requested: map[string]string{auxRBPS: "500"},
			expectedModif: lapi.GenericPropsModify{
				DeleteNamespaces: []string{cbtRecords},
				OverrideProps:    map[string]string{auxRBPS: "500"},
				DeleteProps:      []string{auxWBPS, auxRIOPS, auxWIOPS},
			},
		},
		{
			name:      "all limits requested, nothing deleted",
			fsType:    "ext4",
			requested: map[string]string{auxRBPS: "1", auxWBPS: "2", auxRIOPS: "3", auxWIOPS: "4"},
			expectedModif: lapi.GenericPropsModify{
				DeleteNamespaces: []string{cbtRecords},
				OverrideProps:    map[string]string{auxRBPS: "1", auxWBPS: "2", auxRIOPS: "3", auxWIOPS: "4"},
			},
		},
		{
			// Volumes provisioned before v1.11.3 keep their file system props on the resource definition.
			name:      "block volume also drops the file system props of the resource definition",
			requested: map[string]string{auxRBPS: "1", auxWBPS: "2", auxRIOPS: "3", auxWIOPS: "4"},
			expectedModif: lapi.GenericPropsModify{
				DeleteNamespaces: []string{cbtRecords},
				OverrideProps:    map[string]string{auxRBPS: "1", auxWBPS: "2", auxRIOPS: "3", auxWIOPS: "4"},
				DeleteProps:      []string{fsType, fsMkfs},
			},
		},
		{
			name:      "block volume drops both limits and file system props",
			requested: map[string]string{auxRBPS: "500"},
			expectedModif: lapi.GenericPropsModify{
				DeleteNamespaces: []string{cbtRecords},
				OverrideProps:    map[string]string{auxRBPS: "500"},
				DeleteProps:      []string{auxWBPS, auxRIOPS, auxWIOPS, fsType, fsMkfs},
			},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			m := mocks.ResourceDefinitionProvider{}

			m.EXPECT().Modify(mock.Anything, ExampleResourceID, tc.expectedModif).Return(nil)

			cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{ResourceDefinitions: &m}}, log: logrus.WithField("test", t.Name())}

			err := cl.reconcileInheritedProperties(context.Background(), &volume.Info{
				ID:         volume.ID{ResourceName: ExampleResourceID},
				FsType:     tc.fsType,
				Properties: tc.requested,
			})
			assert.NoError(t, err)
			m.AssertExpectations(t)
		})
	}
}

func TestReconcileVolumeDefinitionFileSystemProps(t *testing.T) {
	const (
		fsType = "FileSystem/Type"
		fsMkfs = "FileSystem/MkfsParams"
	)

	testcases := []struct {
		name          string
		fsType        string
		existing      map[string]string
		expectedModif *lapi.VolumeDefinitionModify
	}{
		{
			name:     "block volume drops inherited file system props",
			existing: map[string]string{fsType: "ext4", fsMkfs: "-O foo", "Aux/other": "keep"},
			expectedModif: &lapi.VolumeDefinitionModify{
				GenericPropsModify: lapi.GenericPropsModify{DeleteProps: []string{fsType, fsMkfs}},
			},
		},
		{
			name:     "block volume without file system props is left alone",
			existing: map[string]string{"Aux/other": "keep"},
		},
		{
			name:     "file system volume keeps its props",
			fsType:   "xfs",
			existing: map[string]string{fsType: "xfs"},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			m := mocks.ResourceDefinitionProvider{}

			m.EXPECT().GetVolumeDefinition(mock.Anything, ExampleResourceID, 0).Return(lapi.VolumeDefinition{
				SizeKib: 1 << 20,
				Props:   tc.existing,
			}, nil)

			if tc.expectedModif != nil {
				m.EXPECT().ModifyVolumeDefinition(mock.Anything, ExampleResourceID, 0, *tc.expectedModif).Return(nil)
			}

			cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{ResourceDefinitions: &m}}, log: logrus.WithField("test", t.Name())}

			err := cl.reconcileVolumeDefinition(context.Background(), &volume.Info{
				ID:          volume.ID{ResourceName: ExampleResourceID},
				FsType:      tc.fsType,
				DeviceBytes: map[int]int64{0: 1 << 30},
			}, "")
			assert.NoError(t, err)
			m.AssertExpectations(t)
		})
	}
}

func TestLinstor_reconcileSnapshotResourcesNodeSelection(t *testing.T) {
	const (
		sourceRD = "pvc-source"
		snapName = "snapshot-1"
		targetRD = "pvc-target"
	)

	testcases := []struct {
		name      string
		snapNodes []string
		preferred []string
		cordoned  []string
		expected  string
	}{
		{
			name:      "selected node holds the snapshot",
			snapNodes: []string{"node-1", "node-2", "node-3"},
			preferred: []string{"node-3", "node-1", "node-2"},
			expected:  "node-3",
		},
		{
			name:      "selected node lacks the snapshot",
			snapNodes: []string{"node-1", "node-2", "node-3"},
			preferred: []string{"node-9", "node-2", "node-1", "node-3"},
			expected:  "node-2",
		},
		{
			name:      "cordoned node is skipped",
			snapNodes: []string{"node-3", "node-1", "node-2"},
			preferred: []string{"node-9", "node-3", "node-1", "node-2"},
			cordoned:  []string{"node-3"},
			expected:  "node-1",
		},
		{
			name:      "cordoned selected node is skipped",
			snapNodes: []string{"node-3", "node-1"},
			preferred: []string{"node-3", "node-1"},
			cordoned:  []string{"node-3"},
			expected:  "node-1",
		},
		{
			name:      "only cordoned nodes hold the snapshot",
			snapNodes: []string{"node-3"},
			preferred: []string{"node-1", "node-3"},
			cordoned:  []string{"node-3"},
			expected:  "node-3",
		},
		{
			name:      "cordoned preferred node wins over a node outside the preferred nodes",
			snapNodes: []string{"node-9", "node-1"},
			preferred: []string{"node-1", "node-2"},
			cordoned:  []string{"node-1"},
			expected:  "node-1",
		},
		{
			name:      "cordoned node outside the preferred nodes is skipped",
			snapNodes: []string{"node-9", "node-10"},
			preferred: []string{"node-1", "node-2"},
			cordoned:  []string{"node-9"},
			expected:  "node-10",
		},
		{
			name:      "snapshot node outside the preferred nodes",
			snapNodes: []string{"node-1"},
			preferred: []string{"node-2"},
			expected:  "node-1",
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			var restoredOn string

			res := mocks.ResourceProvider{}
			res.On("GetAll", mock.Anything, targetRD).Return([]lapi.Resource{}, nil)
			res.On("GetSnapshot", mock.Anything, sourceRD, snapName).Return(lapi.Snapshot{Name: snapName, Nodes: tc.snapNodes}, nil)
			res.On("RestoreSnapshot", mock.Anything, sourceRD, snapName, mock.Anything).Run(func(args mock.Arguments) {
				restoredOn = args.Get(3).(lapi.SnapshotRestore).Nodes[0]
			}).Return(nil)

			nodes := mocks.NodeProvider{}
			for _, n := range tc.snapNodes {
				nodes.On("Get", mock.Anything, n).Return(lapi.Node{Name: n, ConnectionStatus: "ONLINE"}, nil)
			}

			var kubeNodes []runtime.Object
			for _, n := range slices.Compact(slices.Sorted(slices.Values(append(slices.Clone(tc.snapNodes), tc.preferred...)))) {
				kubeNodes = append(kubeNodes, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: n},
					Spec:       corev1.NodeSpec{Unschedulable: slices.Contains(tc.cordoned, n)},
				})
			}

			cl, err := NewLinstor(
				APIClient(&lc.HighLevelClient{Client: &lapi.Client{Resources: &res, Nodes: &nodes}}),
				KubernetesNodes(t.Context(), fake.NewClientset(kubeNodes...)),
			)
			require.NoError(t, err)
			waitCordoned(t, cl, tc.cordoned...)

			preferred := cl.schedulableFirst(t.Context(), tc.preferred)

			snap := &volume.Snapshot{SnapshotId: volume.SnapshotId{SourceName: sourceRD, SnapshotName: snapName}}
			require.NoError(t, cl.reconcileSnapshotResources(t.Context(), snap, targetRD, preferred))
			assert.Equal(t, tc.expected, restoredOn)
		})
	}
}

// waitCordoned waits until the Node cache of cl reports the given nodes as cordoned.
func waitCordoned(t *testing.T, cl *Linstor, nodes ...string) {
	t.Helper()

	require.Eventually(t, func() bool {
		for _, node := range nodes {
			if ok, err := cl.nodeSchedulable(t.Context(), node); err != nil || ok {
				return false
			}
		}

		return true
	}, 5*time.Second, 10*time.Millisecond)
}

func TestKubernetesNodes(t *testing.T) {
	cl := &Linstor{}
	require.NoError(t, KubernetesNodes(t.Context(), fake.NewClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "ready"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cordoned"}, Spec: corev1.NodeSpec{Unschedulable: true}},
	))(cl))

	waitCordoned(t, cl, "cordoned")

	for node, expected := range map[string]bool{"ready": true, "cordoned": false, "unknown": true} {
		ok, err := cl.nodeSchedulable(t.Context(), node)
		assert.NoError(t, err)
		assert.Equal(t, expected, ok, node)
	}

	none, err := NewLinstor(KubernetesNodes(t.Context(), nil))
	require.NoError(t, err)

	ok, err := none.nodeSchedulable(t.Context(), "cordoned")
	assert.NoError(t, err)
	assert.True(t, ok)
}

func TestKubernetesNodesNotSynced(t *testing.T) {
	kube := fake.NewClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cordoned"}, Spec: corev1.NodeSpec{Unschedulable: true}})
	kube.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("nodes"), "", errors.New("missing RBAC"))
	})

	logger, hook := logtest.NewNullLogger()
	cl := &Linstor{log: logrus.NewEntry(logger)}
	require.NoError(t, kubernetesNodes(t.Context(), kube, 50*time.Millisecond)(cl))

	ok, err := cl.nodeSchedulable(t.Context(), "cordoned")
	assert.NoError(t, err)
	assert.True(t, ok)

	// The cordon check being off is reported once.
	require.Eventually(t, func() bool { return len(hook.AllEntries()) > 0 }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Len(t, hook.AllEntries(), 1)
	assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	assert.Contains(t, hook.LastEntry().Message, "Node cache not synced")
}

func TestKubernetesNodesSyncedNoWarning(t *testing.T) {
	logger, hook := logtest.NewNullLogger()
	cl := &Linstor{log: logrus.NewEntry(logger)}
	require.NoError(t, kubernetesNodes(t.Context(), fake.NewClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cordoned"}, Spec: corev1.NodeSpec{Unschedulable: true}},
	), 50*time.Millisecond)(cl))

	waitCordoned(t, cl, "cordoned")
	time.Sleep(100 * time.Millisecond)
	assert.Empty(t, hook.AllEntries())
}

func TestNodeSchedulingOnly(t *testing.T) {
	obj, err := nodeSchedulingOnly(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", ResourceVersion: "42", Labels: map[string]string{"a": "b"}},
		Spec:       corev1.NodeSpec{Unschedulable: true, PodCIDR: "10.0.0.0/24"},
		Status:     corev1.NodeStatus{Images: []corev1.ContainerImage{{Names: []string{"image"}}}},
	})
	require.NoError(t, err)
	assert.Equal(t, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", ResourceVersion: "42"},
		Spec:       corev1.NodeSpec{Unschedulable: true},
	}, obj)

	tombstone := cache.DeletedFinalStateUnknown{Key: "node-1"}
	obj, err = nodeSchedulingOnly(tombstone)
	require.NoError(t, err)
	assert.Equal(t, tombstone, obj)
}

func TestLinstor_schedulableFirst(t *testing.T) {
	cl, err := NewLinstor(KubernetesNodes(t.Context(), fake.NewClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}, Spec: corev1.NodeSpec{Unschedulable: true}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-2"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-3"}, Spec: corev1.NodeSpec{Unschedulable: true}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-4"}},
	)))
	require.NoError(t, err)
	waitCordoned(t, cl, "node-1", "node-3")

	assert.Equal(t, []string{"node-4", "node-2", "node-3", "node-1"}, cl.schedulableFirst(t.Context(), []string{"node-3", "node-4", "node-1", "node-2"}))
}

func TestLinstor_FindSnapsBySourcePagesAfterFiltering(t *testing.T) {
	snap := func(name string, vnr int32, flags ...string) lapi.Snapshot {
		return lapi.Snapshot{
			Name:              name,
			ResourceName:      "res",
			Flags:             append([]string{lapiconsts.FlagSuccessful}, flags...),
			VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: vnr, SizeKib: 1024, VolumeDefinitionProps: map[string]string{linstor.PropertyCSIVolumeName: "pvc"}}},
			Snapshots:         []lapi.SnapshotNode{{CreateTimestamp: &lapi.TimeStampMs{}}},
		}
	}

	all := []lapi.Snapshot{
		snap("snap-a", 0),
		snap("snap-b", 0, lapiconsts.FlagDelete), // being deleted, can't be converted
		snap("snap-c", 1),                        // other member of the consistency group
		snap("snap-d", 0),
		snap("snap-e", 0),
	}

	// Page like LINSTOR does when list options are passed.
	getSnapshots := func(_ context.Context, _ string, opts ...*lapi.ListOpts) ([]lapi.Snapshot, error) {
		result := all
		for _, o := range opts {
			result = result[min(len(result), o.Offset):]
			if o.Limit > 0 {
				result = result[:min(len(result), o.Limit)]
			}
		}

		return result, nil
	}

	m := mocks.ResourceProvider{}
	m.EXPECT().GetSnapshots(mock.Anything, "res").RunAndReturn(getSnapshots).Maybe()
	m.EXPECT().GetSnapshots(mock.Anything, "res", mock.Anything).RunAndReturn(getSnapshots).Maybe()

	cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{Resources: &m}}, log: logrus.WithField("test", t.Name())}
	source := &volume.Info{ID: volume.ID{ResourceName: "res", VolumeNumber: 0}}

	names := func(start, limit int) []string {
		snaps, err := cl.FindSnapsBySource(t.Context(), source, start, limit)
		require.NoError(t, err)

		var result []string
		for _, s := range snaps {
			result = append(result, s.SnapshotName)
		}

		return result
	}

	assert.Equal(t, []string{"snap-a", "snap-d"}, names(0, 2))
	assert.Equal(t, []string{"snap-e"}, names(2, 2))
	assert.Empty(t, names(4, 2))
	assert.Equal(t, []string{"snap-a", "snap-d", "snap-e"}, names(0, 0))
}

func TestLinstor_ListSnapsWithS3Backups(t *testing.T) {
	t.Parallel()

	ts := &lapi.TimeStampMs{Time: time.Unix(1765525033, 0)}
	uploading := lapi.Snapshot{
		Name:         "snap-uploading",
		ResourceName: "pvc-a",
		SnapshotDefinitionProps: map[string]string{
			lapiconsts.NamespcBackupShipping + "/Source/s3/BackupTargetRemote":   "s3",
			lapiconsts.NamespcBackupShipping + "/Source/s3/BackupStartTimestamp": "1765525033750",
			lapiconsts.NamespcBackupShipping + "/Source/s3/ShippingStatus":       "Upload",
		},
		VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0, SizeKib: 1024}},
		Snapshots:         []lapi.SnapshotNode{{SnapshotName: "snap-uploading", CreateTimestamp: ts}},
	}
	// Restored into a resource and snapshot with the same names as the backup's origin.
	downloading := lapi.Snapshot{
		Name:         "snap-restoring",
		ResourceName: "pvc-d",
		SnapshotDefinitionProps: map[string]string{
			lapiconsts.NamespcBackupShipping + "/Target/BackupSrcRemote": "s3",
			lapiconsts.NamespcBackupShipping + "/Target/ShippingStatus":  "Download",
		},
		VolumeDefinitions: []lapi.SnapshotVolumeDefinition{{VolumeNumber: 0, SizeKib: 1024}},
		Snapshots:         []lapi.SnapshotNode{{SnapshotName: "snap-restoring", CreateTimestamp: ts}},
	}
	backups := &lapi.BackupList{Linstor: map[string]lapi.Backup{
		"uploading": {Id: "uploading", OriginRsc: "pvc-a", OriginSnap: "snap-uploading", StartTimestamp: ts, Vlms: []lapi.BackupVolumes{{}}, Shipping: true},
		"done":      {Id: "done", OriginRsc: "pvc-b", OriginSnap: "snap-done", StartTimestamp: ts, Vlms: []lapi.BackupVolumes{{}}, Success: true, Restorable: true},
		"failed":    {Id: "failed", OriginRsc: "pvc-c", OriginSnap: "snap-failed", StartTimestamp: ts, Vlms: []lapi.BackupVolumes{{}}},
		"restoring": {Id: "restoring", OriginRsc: "pvc-d", OriginSnap: "snap-restoring", StartTimestamp: ts, Vlms: []lapi.BackupVolumes{{}}, Success: true, Restorable: true},
		// Incremental backup that uploaded fine, but whose base backup is gone.
		"no-base": {Id: "no-base", OriginRsc: "pvc-e", OriginSnap: "snap-no-base", StartTimestamp: ts, Vlms: []lapi.BackupVolumes{{}}, Success: true},
	}}

	resources := mocks.ResourceProvider{}
	resources.EXPECT().GetSnapshotView(mock.Anything).Return([]lapi.Snapshot{uploading, downloading}, nil)

	remotes := mocks.RemoteProvider{}
	remotes.EXPECT().GetAll(mock.Anything).Return(lapi.RemoteList{S3Remotes: []lapi.S3Remote{{RemoteName: "s3"}}}, nil)

	backupProvider := mocks.BackupProvider{}
	backupProvider.EXPECT().GetAll(mock.Anything, "s3", "", "").Return(backups, nil)

	cl := Linstor{
		client: &lc.HighLevelClient{Client: &lapi.Client{Resources: &resources, Remote: &remotes, Backup: &backupProvider}},
		log:    logrus.WithField("test", t.Name()),
	}

	snaps, err := cl.ListSnaps(context.Background(), 0, 0)
	assert.NoError(t, err)

	got := make(map[string]*volume.Snapshot, len(snaps))
	for _, snap := range snaps {
		got[snap.SnapshotName] = snap
	}

	assert.Len(t, got, 5)
	// The snapshot in the cluster wins over its backup that is still uploading
	assert.False(t, got["snap-uploading"].ReadyToUse)
	assert.Equal(t, int64(1024*KiB), got["snap-uploading"].SizeBytes)
	assert.True(t, got["snap-done"].ReadyToUse)
	assert.False(t, got["snap-failed"].ReadyToUse)
	// The finished backup wins over the snapshot still being downloaded from it
	assert.True(t, got["snap-restoring"].ReadyToUse)
	assert.False(t, got["snap-no-base"].ReadyToUse)
}

func TestLinstor_ControllerExpand(t *testing.T) {
	testcases := []struct {
		name         string
		currentKiB   uint64
		requestedKiB uint64
		expectModify bool
		expectedSize int64
	}{
		{
			name:         "expands a smaller volume",
			currentKiB:   1 << 20,
			requestedKiB: 2 << 20,
			expectModify: true,
			expectedSize: 2 << 30,
		},
		{
			name:         "volume already at the requested size",
			currentKiB:   2 << 20,
			requestedKiB: 2 << 20,
			expectedSize: 2 << 30,
		},
		{
			name:         "volume already larger than requested",
			currentKiB:   3 << 20,
			requestedKiB: 2 << 20,
			expectedSize: 3 << 30,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			m := mocks.ResourceDefinitionProvider{}

			m.EXPECT().GetVolumeDefinition(mock.Anything, ExampleResourceID, 0).Return(lapi.VolumeDefinition{
				SizeKib: tc.currentKiB,
			}, nil)

			if tc.expectModify {
				m.EXPECT().ModifyVolumeDefinition(mock.Anything, ExampleResourceID, 0, lapi.VolumeDefinitionModify{
					SizeKib: tc.requestedKiB,
				}).Return(nil)
			}

			cl := Linstor{client: &lc.HighLevelClient{Client: &lapi.Client{ResourceDefinitions: &m}}, log: logrus.WithField("test", t.Name())}

			vol := &volume.Info{
				ID:          volume.ID{ResourceName: ExampleResourceID},
				DeviceBytes: map[int]int64{0: int64(tc.requestedKiB) * KiB},
			}

			err := cl.ControllerExpand(context.Background(), vol)
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedSize, vol.Size())
			m.AssertExpectations(t)
		})
	}
}

func cbtBaseClient(t *testing.T) (*Linstor, *mocks.ResourceProvider, *mocks.ResourceDefinitionProvider) {
	rm := mocks.NewResourceProvider(t)
	rd := mocks.NewResourceDefinitionProvider(t)
	cl := &Linstor{
		client: &lc.HighLevelClient{Client: &lapi.Client{Resources: rm, ResourceDefinitions: rd}},
		log:    logrus.WithField("test", t.Name()),
	}

	return cl, rm, rd
}

func TestRecordCbtBase(t *testing.T) {
	t.Parallel()

	snap := &lapi.Snapshot{Name: "snap-2", ResourceName: "res", SnapshotDefinitionProps: map[string]string{lapiconsts.NamespcCbt + "/" + lapiconsts.KeyCbtId: "ID2"}}

	testcases := []struct {
		name    string
		rdProps map[string]string
		want    map[string]string
	}{
		{
			name: "first CBT snapshot",
			want: map[string]string{linstor.PropertyCbtLast: "snap-2/ID2"},
		},
		{
			name:    "after another CBT snapshot",
			rdProps: map[string]string{linstor.PropertyCbtLast: "snap-1/ID1"},
			want: map[string]string{
				linstor.PropertyCbtLast:                  "snap-2/ID2",
				linstor.PropertyCbtBasePrefix + "snap-2": "snap-1/ID1",
			},
		},
		{
			name:    "re-created after a failed attempt",
			rdProps: map[string]string{linstor.PropertyCbtLast: "snap-2/ID1"},
			want:    map[string]string{linstor.PropertyCbtLast: "snap-2/ID2"},
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cl, _, rd := cbtBaseClient(t)
			rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", Props: tc.rdProps}, nil).Once()
			rd.EXPECT().Modify(mock.Anything, "res", lapi.GenericPropsModify{OverrideProps: tc.want}).Return(nil).Once()

			require.NoError(t, cl.recordCbtBase(context.Background(), snap))
		})
	}

	t.Run("snapshot without CBT id", func(t *testing.T) {
		t.Parallel()

		cl, _, _ := cbtBaseClient(t)

		require.Error(t, cl.recordCbtBase(context.Background(), &lapi.Snapshot{Name: "snap-2", ResourceName: "res"}))
	})
}

func TestCreateInClusterSnapshotsCbt(t *testing.T) {
	t.Parallel()

	created := []lapi.Snapshot{
		{Name: "snap-2", ResourceName: "res", SnapshotDefinitionProps: map[string]string{lapiconsts.NamespcCbt + "/" + lapiconsts.KeyCbtId: "ID2"}},
		{Name: "other", ResourceName: "res"},
	}

	t.Run("without CBT", func(t *testing.T) {
		t.Parallel()

		cl, rm, _ := cbtBaseClient(t)
		rm.EXPECT().CreateSnapshots(mock.Anything, []lapi.Snapshot{{Name: "snap-2", ResourceName: "res"}}).Return(nil).Once()
		rm.EXPECT().GetSnapshotView(mock.Anything).Return(created, nil).Once()

		snaps, err := cl.createInClusterSnapshots(context.Background(), "snap-2", false, "res")
		require.NoError(t, err)
		assert.Equal(t, created[:1], snaps)
	})

	t.Run("with CBT", func(t *testing.T) {
		t.Parallel()

		cl, rm, rd := cbtBaseClient(t)
		rm.EXPECT().CreateSnapshots(mock.Anything, []lapi.Snapshot{{Name: "snap-2", ResourceName: "res", Flags: []string{lapiconsts.FlagCbt}}}).Return(nil).Once()
		rm.EXPECT().GetSnapshotView(mock.Anything).Return(created, nil).Once()
		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res"}, nil).Once()
		rd.EXPECT().Modify(mock.Anything, "res", lapi.GenericPropsModify{OverrideProps: map[string]string{linstor.PropertyCbtLast: "snap-2/ID2"}}).Return(nil).Once()

		snaps, err := cl.createInClusterSnapshots(context.Background(), "snap-2", true, "res")
		require.NoError(t, err)
		assert.Equal(t, created[:1], snaps)
	})

	t.Run("base not recorded", func(t *testing.T) {
		t.Parallel()

		cl, rm, rd := cbtBaseClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		rm.EXPECT().CreateSnapshots(mock.Anything, []lapi.Snapshot{{Name: "snap-2", ResourceName: "res", Flags: []string{lapiconsts.FlagCbt}}}).Return(nil).Once()
		rm.EXPECT().GetSnapshotView(mock.Anything).Return(created, nil).Once()
		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{}, errors.New("controller restarting")).Once()

		_, err := cl.createInClusterSnapshots(context.Background(), "snap-2", true, "res")
		require.NoError(t, err)
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	})
}

func TestSnapDeleteRemovesCbtBase(t *testing.T) {
	t.Parallel()

	snap := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap-2"}

	testcases := []struct {
		name    string
		rdProps map[string]string
		modify  bool
	}{
		{name: "snapshot without CBT base"},
		{name: "snapshot with CBT base", rdProps: map[string]string{linstor.PropertyCbtBasePrefix + "snap-2": "snap-1/ID1"}, modify: true},
		{name: "base of another snapshot", rdProps: map[string]string{linstor.PropertyCbtBasePrefix + "snap-3": "snap-2/ID2"}},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cl, rm, rd := cbtBaseClient(t)
			rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", ResourceGroupName: "DfltRscGrp", Props: tc.rdProps}, nil).Once()
			rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap-2", mock.Anything).Return(nil).Once()

			if tc.modify {
				// The resource definition is gone if this was its last snapshot.
				rd.EXPECT().Modify(mock.Anything, "res", lapi.GenericPropsModify{DeleteProps: []string{linstor.PropertyCbtBasePrefix + "snap-2"}}).Return(lapi.NotFoundError).Once()
			}

			require.NoError(t, cl.SnapDelete(context.Background(), snap))
		})
	}

	t.Run("CBT base cannot be removed", func(t *testing.T) {
		t.Parallel()

		// The snapshot is gone, so a retry would not find it.
		cl, rm, rd := cbtBaseClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{
			Name: "res", ResourceGroupName: "DfltRscGrp", Props: map[string]string{linstor.PropertyCbtBasePrefix + "snap-2": "snap-1/ID1"},
		}, nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap-2", mock.Anything).Return(nil).Once()
		rd.EXPECT().Modify(mock.Anything, "res", lapi.GenericPropsModify{DeleteProps: []string{linstor.PropertyCbtBasePrefix + "snap-2"}}).Return(errors.New("controller restarting")).Once()

		require.NoError(t, cl.SnapDelete(context.Background(), snap))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	})
}

func TestSnapDeleteFinishesCbtSession(t *testing.T) {
	t.Parallel()

	snap := &volume.SnapshotId{Type: volume.SnapshotTypeInCluster, SourceName: "res", SnapshotName: "snap"}
	inUse := apiCallError(lapiconsts.FailInUse)

	t.Run("session left open", func(t *testing.T) {
		t.Parallel()

		// Whoever opened the session, it is finished with the snapshot.
		cl, rm, rd := cbtBaseClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", ResourceGroupName: "DfltRscGrp"}, nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(inUse).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(nil).Once()

		require.NoError(t, cl.SnapDelete(context.Background(), snap))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	})

	t.Run("still in use after the finish", func(t *testing.T) {
		t.Parallel()

		cl, rm, rd := cbtBaseClient(t)
		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", ResourceGroupName: "DfltRscGrp"}, nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(inUse).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(inUse).Once()

		require.ErrorIs(t, cl.SnapDelete(context.Background(), snap), lapi.ApiCallRcErr(lapiconsts.FailInUse))
	})

	t.Run("in use without a session", func(t *testing.T) {
		t.Parallel()

		// Shipping or cloning keeps the snapshot busy: the error stands.
		cl, rm, rd := cbtBaseClient(t)
		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", ResourceGroupName: "DfltRscGrp"}, nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(inUse).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(lapi.NotFoundError).Once()

		require.ErrorIs(t, cl.SnapDelete(context.Background(), snap), lapi.ApiCallRcErr(lapiconsts.FailInUse))
	})

	t.Run("session cannot be finished", func(t *testing.T) {
		t.Parallel()

		cl, rm, rd := cbtBaseClient(t)
		logger, hook := logtest.NewNullLogger()
		cl.log = logger.WithField("test", t.Name())

		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", ResourceGroupName: "DfltRscGrp"}, nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(inUse).Once()
		rm.EXPECT().FinishCbtSession(mock.Anything, "res", "snap").Return(inUse).Once()

		require.ErrorIs(t, cl.SnapDelete(context.Background(), snap), lapi.ApiCallRcErr(lapiconsts.FailInUse))
		require.NotNil(t, hook.LastEntry())
		assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	})

	t.Run("session of a request of this process", func(t *testing.T) {
		t.Parallel()

		// The deletion is retried once the request is done with it.
		cl, rm, rd := cbtBaseClient(t)
		cl.cbtSessions = map[string]*cbtSession{"res/snap": {users: 1}}

		rd.EXPECT().Get(mock.Anything, "res").Return(lapi.ResourceDefinition{Name: "res", ResourceGroupName: "DfltRscGrp"}, nil).Once()
		rm.EXPECT().DeleteSnapshot(mock.Anything, "res", "snap", mock.Anything).Return(inUse).Once()

		require.ErrorIs(t, cl.SnapDelete(context.Background(), snap), lapi.ApiCallRcErr(lapiconsts.FailInUse))
		assert.Equal(t, 1, cbtSessionUsers(cl, snap))
	})
}
