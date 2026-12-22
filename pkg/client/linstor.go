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

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lapiconsts "github.com/LINBIT/golinstor"
	lapi "github.com/LINBIT/golinstor/client"
	"github.com/LINBIT/golinstor/clonestatus"
	"github.com/LINBIT/golinstor/devicelayerkind"
	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/pborman/uuid"
	"github.com/piraeusdatastore/nri-volume-qos/pkg/meta"
	"github.com/sirupsen/logrus"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"
	"k8s.io/utils/ptr"

	"github.com/piraeusdatastore/linstor-csi/pkg/linstor"
	lc "github.com/piraeusdatastore/linstor-csi/pkg/linstor/highlevelclient"
	"github.com/piraeusdatastore/linstor-csi/pkg/linstor/util"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology/scheduler"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology/scheduler/autoplace"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology/scheduler/autoplacetopology"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology/scheduler/balancer"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology/scheduler/followtopology"
	"github.com/piraeusdatastore/linstor-csi/pkg/topology/scheduler/manual"
	"github.com/piraeusdatastore/linstor-csi/pkg/utils"
	"github.com/piraeusdatastore/linstor-csi/pkg/volume"
)

// Linstor is a high-level client for use with CSI.
type Linstor struct {
	log            *logrus.Entry
	fallbackPrefix string
	client         *lc.HighLevelClient
	mounter        mount.Interface
	resizer        *mount.ResizeFs
	labelBySP      bool
	pollInterval   time.Duration
	// nodeSchedulable reports whether new pods can be scheduled on a node.
	nodeSchedulable func(ctx context.Context, node string) (bool, error)
	// cbtMu guards cbtSessions and cbtSession.users.
	cbtMu sync.Mutex
	// cbtSessions holds the CBT sessions this process started, by
	// "resource/snapshot". Sessions of other callers are left to
	// Cbt/SessionIdleTimeout or SnapDelete.
	cbtSessions map[string]*cbtSession
}

// NewLinstor returns a high-level linstor client for CSI applications to interact with
// By default, it will try to connect with localhost:3370.
func NewLinstor(options ...func(*Linstor) error) (*Linstor, error) {
	// Set up zero values.
	c, err := lc.NewHighLevelClient()
	if err != nil {
		return nil, err
	}
	l := &Linstor{
		fallbackPrefix: "csi-",
		log:            logrus.NewEntry(logrus.New()),
		client:         c,
		labelBySP:      true,
		pollInterval:   5 * time.Second,
		// Outside Kubernetes, every node counts as schedulable.
		nodeSchedulable: func(context.Context, string) (bool, error) { return true, nil },
	}

	l.client.PropertyNamespace = lapiconsts.NamespcAuxiliary

	// run all option functions.
	for _, opt := range options {
		err := opt(l)
		if err != nil {
			return nil, err
		}
	}

	// Add in fields that may have been configured above.
	l.log = l.log.WithFields(logrus.Fields{
		"linstorCSIComponent": "client",
	})

	l.mounter = mount.New("")
	l.resizer = mount.NewResizeFs(utilexec.New())

	l.log.WithFields(logrus.Fields{
		"APIClient":       fmt.Sprintf("%+v", l.client),
		"highLevelClient": fmt.Sprintf("%+v", l),
	}).Debug("generated new linstor client")

	return l, nil
}

// APIClient the configured LINSTOR API client that will be used to communicate
// with the LINSTOR cluster.
func APIClient(c *lc.HighLevelClient) func(*Linstor) error {
	return func(l *Linstor) error {
		cp := l.client
		*cp = *c
		return nil
	}
}

// LogOut sets the Linstor client to write logs to the provided io.Writer
// instead of discarding logs.
func LogOut(out io.Writer) func(*Linstor) error {
	return func(l *Linstor) error {
		l.log.Logger.SetOutput(out)
		return nil
	}
}

// LogFmt sets the format of the log outpout via the provided logrus.Formatter.
func LogFmt(fmt logrus.Formatter) func(*Linstor) error {
	return func(l *Linstor) error {
		l.log.Logger.SetFormatter(fmt)
		return nil
	}
}

func PropertyNamespace(ns string) func(*Linstor) error {
	return func(l *Linstor) error {
		l.client.PropertyNamespace = ns

		return nil
	}
}

func LabelBySP(b bool) func(*Linstor) error {
	return func(l *Linstor) error {
		l.labelBySP = b

		return nil
	}
}

// nodeCacheSyncTimeout is how long KubernetesNodes waits for its Node cache before warning that cordons are ignored.
const nodeCacheSyncTimeout = time.Minute

// KubernetesNodes lets the client read Kubernetes Node objects, so that cordoned nodes can be avoided.
// Nodes are read from an informer cache, stopped when ctx is done, which needs list and watch on nodes. Until the
// cache has synced, or with a nil client, every node counts as schedulable.
//
// Only spec.unschedulable, as set by "kubectl cordon", is checked: nodes with a NoSchedule or NoExecute taint,
// or NotReady nodes, still count as schedulable.
func KubernetesNodes(ctx context.Context, cl kubernetes.Interface) func(*Linstor) error {
	return kubernetesNodes(ctx, cl, nodeCacheSyncTimeout)
}

func kubernetesNodes(ctx context.Context, cl kubernetes.Interface, syncTimeout time.Duration) func(*Linstor) error {
	return func(l *Linstor) error {
		if cl == nil {
			return nil
		}

		// Keep only what nodeSchedulable reads: full Node objects (status, images, conditions) add up on large
		// clusters.
		factory := informers.NewSharedInformerFactoryWithOptions(cl, 0, informers.WithTransform(nodeSchedulingOnly))
		informer := factory.Core().V1().Nodes()
		lister, synced := informer.Lister(), informer.Informer().HasSynced

		factory.Start(ctx.Done())

		logger := logrus.StandardLogger()
		if l.log != nil {
			logger = l.log.Logger
		}

		go func() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(syncTimeout):
			}

			if !synced() {
				logger.WithField("linstorCSIComponent", "client").Warnf("Node cache not synced after %s, "+
					"cordoned nodes are not avoided until it syncs: check that the service account may list and watch nodes", syncTimeout)
			}
		}()

		l.nodeSchedulable = func(_ context.Context, node string) (bool, error) {
			if !synced() {
				return true, nil
			}

			n, err := lister.Get(node)
			if apierrors.IsNotFound(err) {
				// A LINSTOR node without a Kubernetes Node: nothing says it is cordoned.
				return true, nil
			}

			if err != nil {
				return true, err
			}

			return !n.Spec.Unschedulable, nil
		}

		return nil
	}
}

// nodeSchedulingOnly strips a Node down to its name and spec.unschedulable.
func nodeSchedulingOnly(obj any) (any, error) {
	n, ok := obj.(*corev1.Node)
	if !ok {
		return obj, nil
	}

	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: n.Name, ResourceVersion: n.ResourceVersion},
		Spec:       corev1.NodeSpec{Unschedulable: n.Spec.Unschedulable},
	}, nil
}

// LogLevel sets the logging intensity. Debug additionally reports the function
// from which the logger was called.
func LogLevel(s string) func(*Linstor) error {
	return func(l *Linstor) error {
		level, err := logrus.ParseLevel(s)
		if err != nil {
			return fmt.Errorf("unable to use %s as a logging level: %v", s, err)
		}

		l.log.Logger.SetLevel(level)

		// Report function names on debug
		if level == logrus.DebugLevel {
			l.log.Logger.SetReportCaller(true)
		}
		return nil
	}
}

// ListAll returns a sorted list of volumes and status.
func (s *Linstor) ListAll(ctx context.Context) ([]volume.Status, error) {
	var vols []volume.Status

	resourcesByName := make(map[string][]lapi.ResourceWithVolumes)

	resDefs, err := s.client.ResourceDefinitions.GetAll(ctx, lapi.RDGetAllRequest{WithVolumeDefinitions: true})
	if err != nil {
		return nil, err
	}

	allResources, err := s.client.Resources.GetResourceView(ctx)
	if err != nil {
		return nil, err
	}

	for i := range allResources {
		resourcesByName[allResources[i].Name] = append(resourcesByName[allResources[i].Name], allResources[i])
	}

	for i := range resDefs {
		rd := resDefs[i]

		// The volume health is resource-level and shared by every member of a consistency group.
		healthIssue := HealthIssueFromResource(resourcesByName[rd.Name])

		isConsistencyGroup := false

		for vn := range util.ConsistencyGroupVolumes(rd.VolumeDefinitions...) {
			isConsistencyGroup = true

			vol := s.volumeInfoFromResourceDefinition(volume.ID{ResourceName: rd.Name, VolumeNumber: vn}, rd)
			if vol != nil {
				vols = append(vols, volume.Status{Info: *vol, HealthIssue: healthIssue})
			}
		}

		if !isConsistencyGroup {
			vol := s.volumeInfoFromResourceDefinition(volume.ID{ResourceName: rd.Name}, rd)
			if vol != nil {
				vols = append(vols, volume.Status{Info: *vol, HealthIssue: healthIssue})
			}
		}
	}

	sort.Slice(vols, func(i, j int) bool {
		return vols[i].String() < vols[j].String()
	})

	return vols, nil
}

const (
	KiB int64 = 1 << 10
	MiB int64 = 1 << 20
)

func (s *Linstor) AllocationSize(requiredBytes, limitBytes int64, fsType string) (int64, error) {
	requestedSize := requiredBytes
	minVolumeSize := int64(4096)
	maxVolumeSize := limitBytes
	unlimited := maxVolumeSize == 0

	switch fsType {
	case "ext4":
		// mkfs.ext4 will not create a journal for smaller volumes, which makes them unsuitable for fail over.
		minVolumeSize = 2 * MiB
	case "xfs":
		// mkfs.xfs refuses to create volumes smaller than 300MiB
		minVolumeSize = 300 * MiB
	}

	if minVolumeSize > maxVolumeSize && !unlimited {
		return 0, fmt.Errorf("LINSTOR's minimum volume size (%d) exceeds the maximum size limit (%d) of the requested volume", minVolumeSize, maxVolumeSize)
	}
	if requestedSize < minVolumeSize {
		requestedSize = minVolumeSize
	}

	// LINSTOR works on KiB, so ensure our bytes are KiB aligned
	volumeSizeKiB := requestedSize / KiB
	if (requestedSize % KiB) != 0 {
		volumeSizeKiB++
	}

	if !unlimited && volumeSizeKiB*KiB > maxVolumeSize {
		return 0, fmt.Errorf("got request for %d bytes of storage, but needed to allocate %d bytes, violating the %d byte limit",
			requiredBytes, volumeSizeKiB*KiB, maxVolumeSize)
	}

	return volumeSizeKiB * KiB, nil
}

// volumeInfoFromResourceDefinition reads the serialized volume info on the
// lapi.ResourceDefinitionWithVolumeDefinition and constructs a pointer to the
// volume.Info identified by id. Returns nil if the resource does not contain the
// requested volume (i.e. it is not a CSI volume).
func (s *Linstor) volumeInfoFromResourceDefinition(id volume.ID, resDef lapi.ResourceDefinitionWithVolumeDefinition) *volume.Info {
	if slices.Contains(resDef.Flags, lapiconsts.FlagCloning) {
		// Volume is not yet ready
		return nil
	}

	props := make(map[string]string)

	for k, v := range resDef.Props {
		if strings.HasPrefix(k, lapiconsts.NamespcAuxiliary+"/") {
			props[k] = v
		}
	}

	deviceBytes := map[int]int64{}

	// Legacy FS-Type set on the RD level
	fsType := resDef.Props[lapiconsts.NamespcFilesystem+"/"+lapiconsts.KeyFsType]

	for i := range resDef.VolumeDefinitions {
		vd := &resDef.VolumeDefinitions[i]
		deviceBytes[int(*vd.VolumeNumber)] = int64(vd.SizeKib) * KiB

		// Per-VD FS properties should be the same on all VDs, but the one matching the volume id is authoritative.
		if int(*vd.VolumeNumber) == id.VolumeNumber {
			if vdFsType := vd.Props[lapiconsts.NamespcFilesystem+"/"+lapiconsts.KeyFsType]; vdFsType != "" {
				fsType = vdFsType
			}
		}
	}

	if _, ok := deviceBytes[id.VolumeNumber]; !ok {
		// Not a CSI enabled volume
		return nil
	}

	layers := make([]devicelayerkind.DeviceLayerKind, 0, len(resDef.LayerData))
	for i := range resDef.LayerData {
		layers = append(layers, resDef.LayerData[i].Type)
	}

	return &volume.Info{
		ID:                id,
		DeviceBytes:       deviceBytes,
		ResourceGroup:     resDef.ResourceGroupName,
		FsType:            fsType,
		Properties:        props,
		UseQuorum:         resDef.Props["DrbdOptions/Resource/quorum"] != "off",
		SharedStorageSafe: volume.IsSharedStorageSafe(layers),
	}
}

// FindByID retrieves a volume.Info that has an id that matches the CSI volume
// id. Matches the LINSTOR resource name.
func (s *Linstor) FindByID(ctx context.Context, csiVolumeID string) (*volume.Info, error) {
	s.log.WithFields(logrus.Fields{
		"csiVolumeID": csiVolumeID,
	}).Debug("looking up resource by CSI volume id")

	id, err := volume.ParseVolumeId(csiVolumeID)
	if err != nil {
		return nil, err
	}

	res, err := s.client.ResourceDefinitions.Get(ctx, id.ResourceName)
	if err != nil {
		return nil, nil404(err)
	}

	vds, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, id.ResourceName)
	if err != nil {
		return nil, nil404(err)
	}

	return s.volumeInfoFromResourceDefinition(id, lapi.ResourceDefinitionWithVolumeDefinition{
		ResourceDefinition: res,
		VolumeDefinitions:  vds,
	}), nil
}

func (s *Linstor) CompatibleVolumeId(name, pvcNamespace, pvcName string) string {
	if pvcNamespace != "" && pvcName != "" {
		s.log.Debug("try creating valid volume name based on PVC")

		generatedName := fmt.Sprintf("%s-%s", pvcNamespace, pvcName)

		if validResourceName(generatedName) == nil {
			return generatedName
		}
	}

	invalid := validResourceName(name)
	if invalid == nil {
		return name
	}

	s.log.WithField("reason", invalid).Debug("volume name is invalid, will generate fallback")

	uuidv5 := uuid.NewSHA1([]byte(linstor.DriverName), []byte(name))

	return fmt.Sprintf("vol-%s", uuidv5.String())
}

// Create creates the resource definition, volume definition, and assigns the
// resulting resource to LINSTOR nodes.
func (s *Linstor) Create(ctx context.Context, vol *volume.Info, params *volume.Parameters, topologies *csi.TopologyRequirement) error {
	logger := s.log.WithFields(logrus.Fields{
		"volume": fmt.Sprintf("%+v", vol),
	})

	logger.Debug("reconcile resource group from storage class")
	rGroup, err := s.reconcileResourceGroup(ctx, params)
	if err != nil {
		logger.Debugf("reconcile resource group failed: %v", err)
		return err
	}

	logger.Debug("reconcile resource definition for volume")

	_, err = s.reconcileResourceDefinition(ctx, vol.ResourceName, rGroup.Name)
	if err != nil {
		logger.Debugf("reconcile resource definition failed: %v", err)
		return err
	}

	logger.Debug("reconcile volume definition for volume")

	err = s.reconcileVolumeDefinition(ctx, vol, params.FSOpts)
	if err != nil {
		logger.Debugf("reconcile volume definition failed: %v", err)
		return err
	}

	logger.Debug("reconcile volume placement")

	err = s.reconcileResourcePlacement(ctx, vol, params, topologies)
	if err != nil {
		logger.Debugf("reconcile volume placement failed: %v", err)
		return err
	}

	logger.Debug("reconcile extra properties")

	err = s.client.ResourceDefinitions.Modify(ctx, vol.ResourceName, lapi.GenericPropsModify{OverrideProps: vol.Properties})
	if err != nil {
		logger.Debugf("reconcile extra properties failed: %v", err)
		return err
	}

	return nil
}

func (s *Linstor) Clone(ctx context.Context, vol, src *volume.Info, params *volume.Parameters, topologies *csi.TopologyRequirement) error {
	logger := s.log.WithFields(logrus.Fields{
		"source": fmt.Sprintf("%+v", src),
		"volume": fmt.Sprintf("%+v", vol),
	})

	logger.Debug("reconcile resource group from storage class")

	rGroup, err := s.reconcileResourceGroup(ctx, params)
	if err != nil {
		logger.Debugf("reconcile resource group failed: %v", err)
		return err
	}

	logger.Debugf("check for clone status")

	status, err := s.client.ResourceDefinitions.CloneStatus(ctx, src.ResourceName, vol.ResourceName)
	if err != nil {
		if errors.Is(err, lapi.NotFoundError) {
			logger.Debugf("create new cloned volume")

			// Don't set the provisioning marker with the clone: it is deleted here and only set by the
			// reconcile below, once the clone is complete. CreateVolume treats a volume with it as done.
			cloneProps := maps.Clone(vol.Properties)
			delete(cloneProps, linstor.PropertyProvisioningCompletedBy)

			_, err := s.client.ResourceDefinitions.Clone(ctx, src.ResourceName, lapi.ResourceDefinitionCloneRequest{
				Name:          vol.ResourceName,
				LayerList:     params.LayerList,
				ResourceGroup: rGroup.Name,
				// Since LINSTOR 1.35.0 the server grows the volumes as part of the clone, before any placement. Older
				// servers ignore the sizes, and reconcileVolumeDefinition below grows the volumes instead.
				VolumeSizes: cloneVolumeSizesKiB(vol, src),
				// Since LINSTOR 1.32.0 the server applies these to the cloned resource definition right after copying
				// the source properties, so inherited QoS limits never take effect. The reconcile below still runs for
				// retries, which skip this request, and for older servers, which ignore the props.
				GenericPropsModify: lapi.GenericPropsModify{
					OverrideProps: cloneProps,
					DeleteProps: slices.Concat(
						[]string{linstor.PropertyProvisioningCompletedBy},
						staleQoSProps(vol.Properties),
						blockVolumeFileSystemProps(vol.FsType),
					),
				},
			})
			if err != nil {
				logger.Debugf("clone failed: %v", err)
				return err
			}

			status, err = s.client.ResourceDefinitions.CloneStatus(ctx, src.ResourceName, vol.ResourceName)
			if err != nil {
				logger.Debugf("clone status failed: %v", err)
				return err
			}
		} else {
			logger.Debugf("clone status failed: %v", err)
			return err
		}
	}

	for status.Status != clonestatus.Complete {
		logger.Debug("clone in progress, waiting")

		if err := s.waitPollInterval(ctx); err != nil {
			return fmt.Errorf("waiting for clone of '%s': %w", vol.ResourceName, err)
		}

		status, err = s.client.ResourceDefinitions.CloneStatus(ctx, src.ResourceName, vol.ResourceName)
		if err != nil {
			logger.Debugf("clone status failed: %v", err)
			return err
		}
	}

	logger.Debug("reconcile volume definition for volume")

	err = s.reconcileVolumeDefinition(ctx, vol, params.FSOpts)
	if err != nil {
		logger.Debugf("reconcile volume definition failed: %v", err)
		return err
	}

	logger.Debug("reconcile volume placement")

	err = s.reconcileResourcePlacement(ctx, vol, params, topologies)
	if err != nil {
		logger.Debugf("reconcile volume placement failed: %v", err)
		return err
	}

	logger.Debug("reconcile extra properties")

	err = s.reconcileInheritedProperties(ctx, vol)
	if err != nil {
		logger.Debugf("reconcile extra properties failed: %v", err)
		return err
	}

	return nil
}

// cloneVolumeSizesKiB returns the sizes to grow the cloned volume definitions to, indexed by volume number. Volumes
// that do not need to grow get 0, which keeps the source size: LINSTOR rejects sizes smaller than the source.
func cloneVolumeSizesKiB(vol, src *volume.Info) []int64 {
	var sizes []int64

	for vn, size := range vol.DeviceBytes {
		if size <= src.DeviceBytes[vn] {
			continue
		}

		if vn >= len(sizes) {
			sizes = append(sizes, make([]int64, vn+1-len(sizes))...)
		}

		sizes[vn] = size / KiB
	}

	return sizes
}

// qosLimitKeys are the auxiliary property keys (relative to the Aux/ namespace) in which IO QoS limits are stored.
var qosLimitKeys = []string{meta.KeyRBPS, meta.KeyWBPS, meta.KeyRIOPS, meta.KeyWIOPS}

// staleQoSProps returns the IO QoS limit properties that are not part of the requested properties. LINSTOR ignores
// deletes of properties that are not set, so they can be deleted without checking what the resource definition holds.
//
// The keys are deleted one by one on purpose: deleting the whole Aux/qos.linbit.com namespace would also remove the
// requested limits, because the server applies overrides before deletes in the same call.
func staleQoSProps(requested map[string]string) []string {
	var stale []string

	for _, key := range qosLimitKeys {
		prop := lapiconsts.NamespcAuxiliary + "/" + key
		if _, ok := requested[prop]; !ok {
			stale = append(stale, prop)
		}
	}

	return stale
}

// reconcileInheritedProperties applies the requested properties to a resource definition that was created by
// restoring a snapshot or cloning another volume. LINSTOR copies all properties of the source, so IO QoS limits
// that the new volume does not request, for a block volume the file system properties, and the CBT records of
// the source's snapshots would otherwise be inherited from the source volume.
func (s *Linstor) reconcileInheritedProperties(ctx context.Context, vol *volume.Info) error {
	return s.client.ResourceDefinitions.Modify(ctx, vol.ResourceName, lapi.GenericPropsModify{
		OverrideProps:    vol.Properties,
		DeleteProps:      append(staleQoSProps(vol.Properties), blockVolumeFileSystemProps(vol.FsType)...),
		DeleteNamespaces: []string{linstor.PropertyCbtNamespace},
	})
}

var (
	fsTypeProp       = lapiconsts.NamespcFilesystem + "/" + lapiconsts.KeyFsType
	fsMkfsParamsProp = lapiconsts.NamespcFilesystem + "/" + lapiconsts.KeyFsMkfsparameters
	// fileSystemPropKeys are the properties that hold a volume's file system. Volumes provisioned before v1.11.3
	// have them on the resource definition, later ones on the volume definition.
	fileSystemPropKeys = []string{fsTypeProp, fsMkfsParamsProp}
)

// blockVolumeFileSystemProps returns the file system properties to delete from a resource definition created for
// a volume of the given fsType: all of them for a block volume (empty fsType), none for a file system volume. Like
// staleQoSProps, it does not check which are set, since the server ignores deletes of properties that are not set.
func blockVolumeFileSystemProps(fsType string) []string {
	if fsType != "" {
		return nil
	}

	return slices.Clone(fileSystemPropKeys)
}

// staleFileSystemProps returns the file system properties in props that a volume of the given fsType must not have:
// all of them for a block volume (empty fsType), none for a file system volume, whose properties are set as requested.
func staleFileSystemProps(fsType string, props map[string]string) []string {
	var stale []string

	for _, prop := range blockVolumeFileSystemProps(fsType) {
		if _, ok := props[prop]; ok {
			stale = append(stale, prop)
		}
	}

	return stale
}

// fileSystemProps returns the volume-definition properties for a volume's filesystem type and mkfs options;
// empty fsType means a block volume (no filesystem).
func fileSystemProps(fsType, mkfsOpts string) map[string]string {
	if fsType == "" {
		return nil
	}

	return map[string]string{
		fsTypeProp:       fsType,
		fsMkfsParamsProp: mkfsOpts,
	}
}

// CreateConsistencyGroupVolume places a CSI volume as one volume number of the shared LINSTOR resource,
// reserving (or, on retry, reusing) a number tagged with csiName so the call is idempotent.
func (s *Linstor) CreateConsistencyGroupVolume(ctx context.Context, vol *volume.Info, csiName string, requiredBytes int64, params *volume.Parameters, topologies *csi.TopologyRequirement) error {
	logger := s.log.WithFields(logrus.Fields{"resource": vol.ResourceName, "csiName": csiName})

	logger.Debug("reconcile resource group from storage class")

	rGroup, err := s.reconcileResourceGroup(ctx, params)
	if err != nil {
		return err
	}

	logger.Debug("reconcile shared resource definition")

	_, err = s.reconcileResourceDefinition(ctx, vol.ResourceName, rGroup.Name)
	if err != nil {
		return err
	}

	logger.Debug("reserve volume number for member")

	volNr, err := s.reserveVolumeNumber(ctx, vol.ResourceName, csiName, uint64(requiredBytes/KiB), vol.FsType, params.FSOpts)
	if err != nil {
		return err
	}

	// Address the reserved member for the rest of the create flow and the response.
	vol.VolumeNumber = volNr
	vol.DeviceBytes = map[int]int64{volNr: requiredBytes}

	logger.WithField("volumeNumber", volNr).Debug("reconcile resource placement")

	err = s.reconcileResourcePlacement(ctx, vol, params, topologies)
	if err != nil {
		return err
	}

	logger.Debug("reconcile shared resource definition properties")

	err = s.client.ResourceDefinitions.Modify(ctx, vol.ResourceName, lapi.GenericPropsModify{OverrideProps: vol.Properties})
	if err != nil {
		return err
	}

	return nil
}

// RestoreConsistencyGroupVolume restores a member from a group snapshot. vol.VolumeNumber must be the number
// from the member's snapshot ID. LINSTOR restore is whole-resource.
func (s *Linstor) RestoreConsistencyGroupVolume(ctx context.Context, snap *volume.Snapshot, vol *volume.Info, csiName string, params *volume.Parameters, snapParams *volume.SnapshotParameters, topologies *csi.TopologyRequirement) error {
	logger := s.log.WithFields(logrus.Fields{"resource": vol.ResourceName, "csiName": csiName, "volumeNumber": vol.VolumeNumber})

	// A 404 means the shared resource has not been restored yet, so nothing is reserved.
	vds, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, vol.ResourceName)
	if nil404(err) != nil {
		return err
	}

	reserved := slices.Collect(util.ConsistencyGroupVolumeNumberFor(csiName, vds...))

	if slices.Contains(reserved, vol.VolumeNumber) {
		logger.Debug("member already restored and claimed, nothing to do")
		return nil
	}

	logger.Debug("restoring shared resource from group snapshot")

	// Restores the whole shared resource (only the first member triggers it; reconcilers are idempotent).
	if err := s.VolFromSnap(ctx, snap, vol, params, snapParams, topologies); err != nil {
		return err
	}

	logger.Debug("claiming restored volume number for member")

	return s.client.ResourceDefinitions.ModifyVolumeDefinition(ctx, vol.ResourceName, vol.VolumeNumber, lapi.VolumeDefinitionModify{
		GenericPropsModify: lapi.GenericPropsModify{
			OverrideProps: map[string]string{linstor.PropertyCSIVolumeName: csiName},
		},
	})
}

// reserveVolumeNumber returns the volume number of member csiName on the shared resource, allocating one (a
// tagged volume definition) if absent. If a race left several tagged definitions, the lowest is kept and the
// rest removed — "keep lowest" is the same decision for every racer, so concurrent dedup converges.
func (s *Linstor) reserveVolumeNumber(ctx context.Context, resource, csiName string, sizeKib uint64, fsType, mkfsOpts string) (int, error) {
	vds, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, resource)
	if err != nil {
		return -1, err
	}

	reserved := slices.Collect(util.ConsistencyGroupVolumeNumberFor(csiName, vds...))

	if len(reserved) == 0 {
		props := map[string]string{linstor.PropertyCSIVolumeName: csiName}
		maps.Copy(props, fileSystemProps(fsType, mkfsOpts))

		err = s.client.ResourceDefinitions.CreateVolumeDefinition(ctx, resource, lapi.VolumeDefinitionCreate{
			VolumeDefinition: lapi.VolumeDefinition{
				SizeKib: sizeKib,
				Props:   props,
			},
		})
		if err != nil {
			return -1, err
		}

		vds, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, resource)
		if err != nil {
			return -1, err
		}

		reserved = slices.Collect(util.ConsistencyGroupVolumeNumberFor(csiName, vds...))

		if len(reserved) == 0 {
			return -1, fmt.Errorf("volume definition for %q not found after creation on resource %q", csiName, resource)
		}
	}

	slices.Sort(reserved)

	for _, extra := range reserved[1:] {
		s.log.WithFields(logrus.Fields{
			"resource":     resource,
			"csiName":      csiName,
			"volumeNumber": extra,
		}).Warn("removing duplicate consistency-group volume definition")

		if err := nil404(s.client.ResourceDefinitions.DeleteVolumeDefinition(ctx, resource, extra)); err != nil {
			return -1, err
		}
	}

	return reserved[0], nil
}

// Delete removes a persistent volume from LINSTOR.
//
// In order to support Snapshots living longer than their volumes, we have to keep the resource definition around while
// the actual resources are gone. An elegant way to go about this is by simply deleting the volume definition. This
// hides
func (s *Linstor) Delete(ctx context.Context, id volume.ID) error {
	log := s.log.WithFields(logrus.Fields{
		"volume": id,
	})
	log.Info("deleting volume")

	// A shared consistency-group resource backs several members: removing one leaves the resource intact; only
	// the last member tears it down. Standalone volumes have no sibling members and take the full teardown.
	vds, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, id.ResourceName)
	if err != nil {
		// A missing resource definition means the volume is already gone.
		return nil404(err)
	}

	otherMembers := 0

	for vn := range util.ConsistencyGroupVolumes(vds...) {
		if vn != id.VolumeNumber {
			otherMembers++
		}
	}

	if otherMembers == 0 {
		// We are the only member -> proceed with normal deletion
		return s.deleteResource(ctx, id.ResourceName)
	}

	log.Info("removing consistency-group member volume definition, keeping shared resource")

	if err := nil404(s.client.ResourceDefinitions.DeleteVolumeDefinition(ctx, id.ResourceName, id.VolumeNumber)); err != nil {
		return err
	}

	// A concurrent sibling delete may have removed the others meanwhile, so re-check
	vds, err = s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, id.ResourceName)
	if err != nil {
		return nil404(err)
	}

	for range util.ConsistencyGroupVolumes(vds...) {
		log.Info("another volume definition exists, not deleting")
		return nil
	}

	log.Info("no other volume definition left, deleting")

	return s.deleteResource(ctx, id.ResourceName)
}

// deleteResource tears down a whole resource; used for standalone volumes and a group's last member.
func (s *Linstor) deleteResource(ctx context.Context, rdName string) error {
	// Remember the resource group: the resource definition may be gone after the truncate.
	rDef, err := s.client.ResourceDefinitions.Get(ctx, rdName)
	if err != nil {
		return nil404(err)
	}

	for {
		resources, err := s.client.Resources.GetAll(ctx, rdName)
		if err != nil {
			return nil404(err)
		}

		// Wait until all resources are gone. This may take some time in the case of NFS controlled volumes
		if !slices.ContainsFunc(resources, func(r lapi.Resource) bool {
			return r.State != nil && r.State.InUse != nil && *r.State.InUse
		}) {
			break
		}

		time.Sleep(5 * time.Second)
	}

	// Truncating removes all resources in one server-side operation, so there is no window in
	// which the balancer could re-create replicas, nor a need to delete diskless resources first.
	err = s.client.ResourceDefinitions.Truncate(ctx, rdName, &lapi.ResourceDefinitionTruncateOpts{
		// Delete the resource definition unless snapshots keep it alive; the emptiness check
		// happens server-side, atomically after the truncate completed.
		DeleteEmptyResourceDefinition: true,
	})
	if nil404(err) != nil {
		return err
	}

	// If snapshots kept the resource definition alive, delete the volume definitions: this marks
	// the normal deletion as complete, hiding the volume while the snapshots live on.
	vds, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, rdName)
	if nil404(err) != nil {
		return err
	}

	// Sort descending, volume 0 should be the last to be removed
	slices.SortFunc(vds, func(a, b lapi.VolumeDefinition) int {
		return cmp.Compare(*b.VolumeNumber, *a.VolumeNumber)
	})

	for _, vd := range vds {
		err = s.client.ResourceDefinitions.DeleteVolumeDefinition(ctx, rdName, int(*vd.VolumeNumber))
		if nil404(err) != nil {
			return err
		}
	}

	return s.deleteResourceGroupIfUnused(ctx, rDef.ResourceGroupName)
}

// AccessibleTopologies returns a list of pointers to csi.Topology from where the
// volume is reachable, based on the localStoragePolicy reported by the volume.
func (s *Linstor) AccessibleTopologies(ctx context.Context, id volume.ID, params *volume.Parameters) ([]*csi.Topology, error) {
	volumeScheduler, err := s.schedulerByPlacementPolicy(params.PlacementPolicy)
	if err != nil {
		return nil, err
	}

	return volumeScheduler.AccessibleTopologies(ctx, id.ResourceName, params.AllowRemoteVolumeAccess)
}

func (s *Linstor) schedulerByPlacementPolicy(policy topology.PlacementPolicy) (scheduler.Interface, error) {
	switch policy {
	case topology.AutoPlace:
		return autoplace.NewScheduler(s.client), nil
	case topology.Manual:
		return manual.NewScheduler(s.client), nil
	case topology.FollowTopology:
		return followtopology.NewScheduler(s.client, s.log), nil
	case topology.Balanced:
		return balancer.NewScheduler(s.client, s.log)
	case topology.AutoPlaceTopology:
		return autoplacetopology.NewScheduler(s.client, s.log), nil
	default:
		return nil, fmt.Errorf("unsupported volume scheduler: %s", policy)
	}
}

func (s *Linstor) GetLegacyVolumeParameters(ctx context.Context, id volume.ID) (*volume.Parameters, error) {
	rd, err := s.client.ResourceDefinitions.Get(ctx, id.ResourceName)
	if err != nil {
		return nil, err
	}

	raw, ok := rd.Props[linstor.LegacyParameterPassKey]
	if !ok {
		return nil, nil
	}

	decoded := struct {
		Parameters map[string]string `json:"parameters"`
	}{}

	err = json.Unmarshal([]byte(raw), &decoded)
	if err != nil {
		return nil, err
	}

	params, err := volume.NewParameters(decoded.Parameters, s.client.PropertyNamespace)
	if err != nil {
		return nil, err
	}

	return &params, nil
}

// Attach idempotently creates a resource on the given node.
func (s *Linstor) Attach(ctx context.Context, id volume.ID, node string, rwxBlock bool) (string, error) {
	s.log.WithFields(logrus.Fields{
		"volume":     id,
		"targetNode": node,
	}).Info("attaching volume")

	// For RWX volumes LINSTOR manages allow-two-primaries (or activation on both nodes for
	// shared storage pools) itself, keeping it set only while a live migration needs it.
	err := s.client.Resources.MakeAvailable(ctx, id.ResourceName, node, lapi.ResourceMakeAvailable{
		AutoManageDualPrimary: rwxBlock,
	})
	if err != nil {
		return "", err
	}

	vol, err := s.client.Resources.GetVolume(ctx, id.ResourceName, node, id.VolumeNumber)
	if err != nil {
		return "", err
	}

	return vol.DevicePath, nil
}

// Detach reverts a previous Attach, removing temporary resources from the node.
func (s *Linstor) Detach(ctx context.Context, id volume.ID, node string) error {
	log := s.log.WithFields(logrus.Fields{
		"volume":     id,
		"targetNode": node,
	})

	log.Info("detaching volume")

	// A consistency-group sibling may still be mounted on the node: treat LINSTOR's FailInUse
	// rejection as "a sibling still needs it" (race-free, no separate in-use check).
	err := s.client.Resources.UnmakeAvailable(ctx, id.ResourceName, node)
	if errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInUse)) {
		log.Info("resource still in use, keeping attachment")
		return nil
	}

	return nil404(err)
}

// CapacityBytes returns the amount of free space in the storage pool specified by the params and topology.
// Nodes that have any of the missingKeys topology keys are not counted.
func (s *Linstor) CapacityBytes(ctx context.Context, storagePools []string, overProvision *float64, segments map[string]string, missingKeys ...string) (int64, error) {
	log := s.log.WithField("storage-pools", storagePools).WithField("segments", segments).WithField("missing", missingKeys)

	var requestedStoragePools []string

	for k := range segments {
		if strings.HasPrefix(k, topology.LinstorStoragePoolKeyPrefix) {
			requestedStoragePools = append(requestedStoragePools, k[len(topology.LinstorStoragePoolKeyPrefix):])
		}
	}

	log.Trace("request nodes for segments")

	requestedNodes, err := s.client.NodesForTopology(ctx, segments, missingKeys...)
	if err != nil {
		return 0, fmt.Errorf("unable to get capacity: %w", err)
	}

	log.WithField("nodes", requestedNodes).Trace("got nodes")
	log.Trace("get storage pools")

	cached := true
	pools, err := s.client.Nodes.GetStoragePoolView(ctx, &lapi.ListOpts{Cached: &cached})
	if err != nil {
		return 0, fmt.Errorf("unable to get capacity: %w", err)
	}

	allNodes, err := s.client.Nodes.GetAll(ctx)
	if err != nil {
		return 0, fmt.Errorf("unable to get nodes: %w", err)
	}

	var filteredNodes []string

	for i := range allNodes {
		node := &allNodes[i]

		if !slices.Contains(requestedNodes, node.Name) {
			continue
		}

		if slices.Contains(node.Flags, lapiconsts.FlagEvicted) || slices.Contains(node.Flags, lapiconsts.FlagEvacuate) {
			continue
		}

		if node.Props[lapiconsts.KeyAutoplaceAllowTarget] == "false" {
			continue
		}

		filteredNodes = append(filteredNodes, node.Name)
	}

	requestedNodes = filteredNodes

	usable := func(sp *lapi.StoragePool) bool {
		log := log.WithField("pool-to-check", sp.StoragePoolName).WithField("node", sp.NodeName)

		switch {
		case !slices.Contains(requestedNodes, sp.NodeName):
			log.Trace("not an allowed node")
		case len(requestedStoragePools) > 0 && !slices.Contains(requestedStoragePools, sp.StoragePoolName):
			log.Trace("not an allowed storage pool")
		case sp.ProviderKind == lapi.DISKLESS:
			log.Trace("not adding diskless pool")
		case len(storagePools) > 0 && !slices.Contains(storagePools, sp.StoragePoolName):
			log.Trace("not a requested storage pool")
		default:
			return true
		}

		return false
	}

	// A shared space is visible on several nodes but only has its free space once.
	spaces := make(map[string][]*lapi.StoragePool)

	for i := range pools {
		space := util.SpaceName(&pools[i])
		spaces[space] = append(spaces[space], &pools[i])
	}

	totalKiB := int64(0)

	for _, space := range slices.Sorted(maps.Keys(spaces)) {
		spacePools := spaces[space]
		log := log.WithField("space", space)

		idx := slices.IndexFunc(spacePools, usable)
		if idx < 0 {
			continue
		}

		// Rows of other nodes may lack capacity data, e.g. when their satellite is offline.
		rep := spacePools[idx]

		overProvision := overProvision
		for _, sp := range spacePools {
			overProvision = restrictOverProvision(sp, overProvision)
		}

		if overProvision != nil {
			virtualCapacity := float64(rep.TotalCapacity) * *overProvision

			reservedCapacity, err := s.client.ReservedCapacity(ctx, spacePools...)
			if err != nil {
				return 0, fmt.Errorf("failed to fetch reserved capacity: %w", err)
			}

			if reservedCapacity > int64(virtualCapacity) {
				log.Trace("ignoring space with exhausted capacity")
				continue
			}

			log.WithField("add-capacity", int64(virtualCapacity)-reservedCapacity).Trace("adding space capacity")
			totalKiB += int64(virtualCapacity) - reservedCapacity
		} else {
			log.WithField("add-capacity", rep.FreeCapacity).Trace("adding space capacity")
			totalKiB += rep.FreeCapacity
		}
	}

	return totalKiB * KiB, nil
}

// restrictOverProvision applies LINSTOR's own over-provision knobs of the pool if they are more restrictive than
// the current ratio. The more specific property takes precedence over the generic fallback.
// TODO: LINSTOR also applies the generic ratio to the free capacity (MaxFreeCapacityOversubscriptionRatio).
func restrictOverProvision(sp *lapi.StoragePool, overProvision *float64) *float64 {
	val, ok := sp.Props[lapiconsts.KeyStorPoolMaxTotalCapacityOversubscriptionRatio]
	if !ok {
		val, ok = sp.Props[lapiconsts.KeyStorPoolMaxOversubscriptionRatio]
	}

	if !ok {
		return overProvision
	}

	f, err := strconv.ParseFloat(val, 64)
	if err != nil || (overProvision != nil && *overProvision <= f) {
		return overProvision
	}

	return &f
}

// OnlySharedStoragePools reports whether the given storage pools are all backed by a shared
// space, i.e. the volume data is accessible from multiple nodes without replication.
// A configured pool that exists on no node is an error rather than being silently ignored.
func (s *Linstor) OnlySharedStoragePools(ctx context.Context, pools []string) (bool, error) {
	if len(pools) == 0 {
		// Without an explicit storage pool selection we cannot tell where the volume ends up.
		return false, nil
	}

	cached := true

	// The cached view can lag briefly after pool reconfiguration; acceptable for a
	// create-time validation.
	sps, err := s.client.Nodes.GetStoragePoolView(ctx, &lapi.ListOpts{Cached: &cached})
	if err != nil {
		return false, fmt.Errorf("failed to check storage pools for shared spaces: %w", err)
	}

	notFound := sets.New(pools...)

	for i := range sps {
		if !slices.Contains(pools, sps[i].StoragePoolName) {
			continue
		}

		notFound.Delete(sps[i].StoragePoolName)

		if !util.IsSharedSpace(&sps[i]) {
			return false, nil
		}
	}

	if notFound.Len() > 0 {
		return false, fmt.Errorf("storage pool(s) %s not found on any node", strings.Join(sets.List(notFound), ", "))
	}

	return true, nil
}

func (s *Linstor) CompatibleSnapshotId(name string) string {
	invalid := validResourceName(name)
	if invalid == nil {
		return name
	}

	s.log.WithField("reason", invalid).Debug("snapshot name is invalid, will generate fallback")

	uuidv5 := uuid.NewSHA1([]byte(linstor.DriverName), []byte(name))

	return fmt.Sprintf("snapshot-%s", uuidv5.String())
}

// SnapCreate calls LINSTOR to create a new snapshot name "id" or backup of the volume "sourceVolId".
func (s *Linstor) SnapCreate(ctx context.Context, id string, params *volume.SnapshotParameters, sourceVolIds ...volume.ID) ([]*volume.Snapshot, error) {
	// We only need to take a snapshot for every resource
	sourceResources := sets.New[string]()
	for _, id := range sourceVolIds {
		sourceResources.Insert(id.ResourceName)
	}

	var lsnaps []lapi.Snapshot
	var err error

	if params.Type == volume.SnapshotTypeInCluster {
		lsnaps, err = s.createInClusterSnapshots(ctx, id, params.ChangedBlockTracking, sourceResources.UnsortedList()...)
	} else {
		lsnaps, err = s.reconcileBackup(ctx, id, params, sourceResources.UnsortedList()...)
	}

	if err != nil {
		return nil, err
	}

	result := make([]*volume.Snapshot, 0, len(lsnaps))
	errs := make([]error, 0, len(lsnaps))

	for i := range lsnaps {
		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnaps[i])

		for i := range csiSnaps {
			csiSnaps[i].Type = params.Type
		}

		result = append(result, csiSnaps...)
		errs = append(errs, err)
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	return result, nil
}

func (s *Linstor) createInClusterSnapshots(ctx context.Context, id string, cbt bool, sourceResourceNames ...string) ([]lapi.Snapshot, error) {
	log := s.log.WithField("id", id)

	log.Debug("Creating in-cluster snapshot")

	snapConfigs := make([]lapi.Snapshot, 0, len(sourceResourceNames))

	for _, sourceResource := range sourceResourceNames {
		snapConfig := lapi.Snapshot{
			Name:         id,
			ResourceName: sourceResource,
		}

		if cbt {
			snapConfig.Flags = []string{lapiconsts.FlagCbt}
		}

		snapConfigs = append(snapConfigs, snapConfig)
	}

	err := s.client.Resources.CreateSnapshots(ctx, snapConfigs...)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshots: %w", err)
	}

	log.Debug("Fetch newly created snapshot")

	lsnap, err := s.client.Resources.GetSnapshotView(ctx)
	if err != nil {
		return nil, err
	}

	lsnap = slices.DeleteFunc(lsnap, func(snapshot lapi.Snapshot) bool {
		return snapshot.Name != id
	})

	if cbt {
		for i := range lsnap {
			// The snapshot exists either way, and a retry would not get here
			// again: without the record, a delta to this snapshot falls back
			// to a full backup.
			if err := s.recordCbtBase(ctx, &lsnap[i]); err != nil {
				log.WithError(err).WithField("resource", lsnap[i].ResourceName).Warn("failed to record the CBT base of the snapshot, continuing without it")
			}
		}
	}

	return lsnap, nil
}

// recordCbtBase stores on the resource definition which CBT snapshot came
// before the new snapshot, see linstor.PropertyCbtBasePrefix.
func (s *Linstor) recordCbtBase(ctx context.Context, snap *lapi.Snapshot) error {
	cbtID := snap.SnapshotDefinitionProps[lapiconsts.NamespcCbt+"/"+lapiconsts.KeyCbtId]
	if cbtID == "" {
		return fmt.Errorf("snapshot has no %s/%s property, changed block tracking needs LINSTOR 1.36.0", lapiconsts.NamespcCbt, lapiconsts.KeyCbtId)
	}

	rd, err := s.client.ResourceDefinitions.Get(ctx, snap.ResourceName)
	if err != nil {
		return fmt.Errorf("failed to get resource definition: %w", err)
	}

	props := map[string]string{linstor.PropertyCbtLast: snap.Name + "/" + cbtID}

	// A snapshot created again under the same name after a failed attempt
	// has no base: the old one was itself.
	if last := rd.Props[linstor.PropertyCbtLast]; last != "" && !strings.HasPrefix(last, snap.Name+"/") {
		props[linstor.PropertyCbtBasePrefix+snap.Name] = last
	}

	return s.client.ResourceDefinitions.Modify(ctx, snap.ResourceName, lapi.GenericPropsModify{OverrideProps: props})
}

// reconcileBackup ensure a backup exists at the given remote
func (s *Linstor) reconcileBackup(ctx context.Context, id string, params *volume.SnapshotParameters, sourceResourceNames ...string) ([]lapi.Snapshot, error) {
	log := s.log.WithField("id", id)

	if len(sourceResourceNames) != 1 {
		return nil, fmt.Errorf("group snapshots not supported for snapshots of type '%s'", params.Type)
	}

	sourceResouce := sourceResourceNames[0]

	log.Debug("reconcile remote")

	err := s.ReconcileRemote(ctx, params)
	if err != nil {
		return nil, err
	}

	switch params.Type {
	case volume.SnapshotTypeS3:
		info, err := s.client.Backup.Info(ctx, params.RemoteName, lapi.BackupInfoRequest{
			SrcRscName:  sourceResouce,
			SrcSnapName: id,
		})
		if nil404(err) != nil {
			return nil, fmt.Errorf("error checking for existing S3 backup: %w", err)
		}

		if info == nil {
			incremental := params.AllowIncremental

			// Bound the chain length/age when requested: forcing a fresh full
			// starts a new chain so older backups eventually become reclaimable.
			if incremental && (params.MaxIncrements > 0 || params.FullSnapshotAfter > 0) {
				forceFull, err := s.backupChainExhausted(ctx, params, sourceResouce)
				if err != nil {
					return nil, err
				}

				if forceFull {
					log.WithField("resource", sourceResouce).Info("incremental backup chain limit reached, forcing a full backup")

					incremental = false
				}
			}

			_, err := s.client.Backup.Create(ctx, params.RemoteName, lapi.BackupCreate{
				RscName:     sourceResouce,
				SnapName:    id,
				Incremental: incremental,
			})
			if err != nil {
				return nil, fmt.Errorf("error creating S3 backup: %w", err)
			}
		}

		snap, err := s.client.Resources.GetSnapshot(ctx, sourceResouce, id)
		if err != nil {
			return nil, fmt.Errorf("error fetching snapshot for backup: %w", err)
		}

		return []lapi.Snapshot{snap}, nil
	case volume.SnapshotTypeLinstor:
		kv, err := s.client.KeyValueStore.Get(ctx, linstor.LinstorBackupKVName)
		if nil404(err) != nil {
			return nil, fmt.Errorf("error checking for existing LINSTOR backup: %w", err)
		}

		var snapName string

		if kv == nil || kv.Props[id] == "" {
			yes := true

			snapName, err = s.client.Backup.Ship(ctx, params.RemoteName, lapi.BackupShipRequest{
				SrcRscName:   sourceResouce,
				DstRscName:   "backup-" + sourceResouce,
				DstStorPool:  params.LinstorTargetStoragePool,
				DownloadOnly: &yes,
			})
			if err != nil {
				return nil, fmt.Errorf("error creating LINSTOR backup: %w", err)
			}

			// Store the name of the created snapshot in the LINSTOR KV. We need this because if some later stage fails,
			// for example because the snapshot did not get ready in time, we do not want to create a second backup.
			// Instead, we check the KV for the provided snapshot ID, which maps to the hopefully existing local
			// snapshot name.
			err = s.client.KeyValueStore.CreateOrModify(ctx, linstor.LinstorBackupKVName, lapi.GenericPropsModify{
				OverrideProps: map[string]string{
					id: fmt.Sprintf("%s/%s", sourceResouce, snapName),
				},
			})
			if err != nil {
				return nil, fmt.Errorf("error storing LINSTOR backup name property: %w", err)
			}
		} else {
			snapName = kv.Props[id]
		}

		snap, err := s.client.Resources.GetSnapshot(ctx, sourceResouce, snapName)
		if err != nil {
			return nil, fmt.Errorf("error fetching snapshot for backup: %w", err)
		}

		return []lapi.Snapshot{snap}, nil
	default:
		return nil, fmt.Errorf("unsupported snapshot type '%s', don't know how to create a backup", params.Type)
	}
}

// backupChainExhausted reports whether the next S3 backup of rscName should be a
// full backup instead of an incremental, based on the MaxIncrements and
// FullSnapshotAfter snapshot parameters. It reconstructs the current incremental
// chain from the backups already present on the remote (following based_on_id)
// and returns true once the chain has at least MaxIncrements increments or its
// full backup is older than FullSnapshotAfter. It returns false when there are
// no backups yet (the next backup is full regardless).
func (s *Linstor) backupChainExhausted(ctx context.Context, params *volume.SnapshotParameters, rscName string) (bool, error) {
	backups, err := s.client.Backup.GetAll(ctx, params.RemoteName, rscName, "")
	if err != nil {
		if errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInvldRemoteName)) {
			// No remote yet -> nothing to base an incremental on.
			return false, nil
		}

		return false, fmt.Errorf("failed to list backups while determining incremental chain length: %w", err)
	}

	if backups == nil || len(backups.Linstor) == 0 {
		return false, nil
	}

	increments, fullStart := incrementChainLength(backups.Linstor, rscName)

	if params.MaxIncrements > 0 && increments >= params.MaxIncrements {
		return true, nil
	}

	if params.FullSnapshotAfter > 0 && !fullStart.IsZero() && time.Since(fullStart) >= params.FullSnapshotAfter {
		return true, nil
	}

	return false, nil
}

// referencedBackupIDs returns the set of backup IDs that are the base of another
// (newer) incremental backup in byID. A backup in this set must not be deleted
// on its own, as the increment based on it would be left dangling.
//
// Note that "based_on_id" carries a ".meta" suffix that the backup ID / map key
// does not, so it has to be stripped before comparing (a quirk of the LINSTOR
// backup REST API).
func referencedBackupIDs(byID map[string]lapi.Backup) map[string]bool {
	referenced := make(map[string]bool, len(byID))

	for id := range byID {
		if base := byID[id].BasedOnId; base != "" {
			referenced[strings.TrimSuffix(base, ".meta")] = true
		}
	}

	return referenced
}

// incrementChainLength reconstructs the current incremental backup chain for
// rscName from byID and returns the number of increments in it (0 for a
// full-only chain) together with the start time of the chain's full backup. A
// new backup is based on the most recently completed backup, so the chain is
// walked back from there following based_on_id.
func incrementChainLength(byID map[string]lapi.Backup, rscName string) (int, time.Time) {
	var (
		leafID string
		leafTS time.Time
	)

	for id := range byID {
		b := byID[id]
		// Only consider completed backups of this resource: a new incremental is
		// based on the most recent successful backup, so in-progress or failed
		// entries must not be picked as the chain leaf or skew its length.
		if b.OriginRsc != rscName || !b.Success {
			continue
		}

		ts := backupTimestamp(&b)
		if leafID == "" || ts.After(leafTS) {
			leafID, leafTS = id, ts
		}
	}

	if leafID == "" {
		return 0, time.Time{}
	}

	increments := 0
	fullStart := time.Time{}
	seen := make(map[string]bool, len(byID))

	for cur := leafID; cur != "" && !seen[cur]; {
		seen[cur] = true

		b, ok := byID[cur]
		if !ok {
			break
		}

		if b.BasedOnId == "" {
			fullStart = backupTimestamp(&b)
			break
		}

		increments++
		cur = strings.TrimSuffix(b.BasedOnId, ".meta")
	}

	return increments, fullStart
}

// backupTimestamp returns the most meaningful timestamp for ordering backups,
// preferring the finished time and falling back to the start time.
func backupTimestamp(b *lapi.Backup) time.Time {
	if b.FinishedTimestamp != nil {
		return b.FinishedTimestamp.Time
	}

	if b.StartTimestamp != nil {
		return b.StartTimestamp.Time
	}

	return time.Time{}
}

func (s *Linstor) ReconcileRemote(ctx context.Context, params *volume.SnapshotParameters) error {
	log := s.log.WithField("remote-name", params.RemoteName)

	switch params.Type {
	case volume.SnapshotTypeInCluster:
		log.Debug("nothing to do for in-cluster snapshot")
		return nil
	case volume.SnapshotTypeS3:
		log.Debug("search for S3 remote with matching name")

		remotes, err := s.client.Remote.GetAllS3(ctx)
		if err != nil {
			return fmt.Errorf("failed to list existing remotes: %w", err)
		}

		for _, r := range remotes {
			if r.RemoteName == params.RemoteName {
				log.WithField("remote", r).Debug("found existing S3 remote with matching name")
				return nil
			}
		}

		log.Debug("No existing remote found, creating a new one")

		err = s.client.Remote.CreateS3(ctx, lapi.S3Remote{
			RemoteName:   params.RemoteName,
			Bucket:       params.S3Bucket,
			Region:       params.S3SigningRegion,
			Endpoint:     params.S3Endpoint,
			AccessKey:    params.S3AccessKey,
			SecretKey:    params.S3SecretKey,
			UsePathStyle: params.S3UsePathStyle,
		})
		if err != nil {
			return fmt.Errorf("failed to create new S3 remote: %w", err)
		}

		return nil
	case volume.SnapshotTypeLinstor:
		log.Debug("search for LINSTOR remote with matching name")

		remotes, err := s.client.Remote.GetAllLinstor(ctx)
		if err != nil {
			return fmt.Errorf("failed to list existing remotes: %w", err)
		}

		for _, r := range remotes {
			if r.RemoteName == params.RemoteName {
				log.WithField("remote", r).Debug("found existing LINSTOR remote with matching name")
				return nil
			}
		}

		log.Debug("No existing remote found, creating a new one")

		err = s.client.Remote.CreateLinstor(ctx, lapi.LinstorRemote{
			RemoteName: params.RemoteName,
			Url:        params.LinstorTargetUrl,
			ClusterId:  params.LinstorTargetClusterID,
		})
		if err != nil {
			return fmt.Errorf("failed to create new LINSTOR remote: %w", err)
		}

		return nil
	default:
		return fmt.Errorf("unsupported snapshot type '%s', don't know how to configure remote", params.Type)
	}
}

// SnapDelete calls LINSTOR to delete the snapshot based on the CSI Snapshot ID.
func (s *Linstor) SnapDelete(ctx context.Context, snap *volume.SnapshotId) error {
	log := s.log.WithField("snapshot", snap)

	if snap.Type == volume.SnapshotTypeS3 {
		log.WithField("remote", snap.Remote).Debug("deleting backup from remote")

		// List all backups for the resource (not just this snapshot's): an
		// incremental is "based on" an earlier backup, and LINSTOR refuses to
		// delete one another increment still depends on, so we need the full set.
		backups, err := s.client.Backup.GetAll(ctx, snap.Remote, snap.SourceName, "")
		if err != nil && !errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInvldRemoteName)) {
			// Ignore errors caused by missing remotes: no remote -> no snapshots to delete.
			return fmt.Errorf("failed to list backups for snapshot %s: %w", snap.String(), err)
		}

		if backups != nil {
			// Build the set of backup IDs that are the base of another (newer)
			// incremental backup.
			referenced := referencedBackupIDs(backups.Linstor)

			// Collect the backups belonging to the snapshot we are deleting.
			var ownIDs []string
			for id := range backups.Linstor {
				// LINSTOR may return some extra results
				if backups.Linstor[id].OriginRsc != snap.SourceName || backups.Linstor[id].OriginSnap != snap.SnapshotName {
					log.WithField("remote_id", id).Debug("Skipping backup with wrong resource or snapshot name")
					continue
				}

				ownIDs = append(ownIDs, id)
			}

			// If a backup is still the base of another increment, deleting it
			// would need a cascade that also drops the increments we want to keep.
			// Defer instead by returning a retryable error (this also skips the
			// local cleanup below); the external-snapshotter retries until the
			// dependents are gone and the chain drains newest-first.
			for _, id := range ownIDs {
				if referenced[id] {
					log.WithField("remote_id", id).Info("backup is still the base of a newer incremental backup, deferring deletion")

					return fmt.Errorf("backup %s for snapshot %s is still the base of a newer incremental backup; "+
						"deferring deletion until the dependent backups are removed", id, snap.String())
				}
			}

			for _, id := range ownIDs {
				err := s.client.Backup.DeleteAll(ctx, snap.Remote, lapi.BackupDeleteOpts{
					ID: id,
				})
				if nil404(err) != nil {
					return fmt.Errorf("failed to delete backup %s: %w", id, err)
				}
			}
		}
	}

	log.Debug("deleting local snapshot")

	// Remember the resource group: when LINSTOR deletes the empty resource definition together
	// with the snapshot, it can no longer be looked up afterwards.
	rDef, err := s.client.ResourceDefinitions.Get(ctx, snap.SourceName)
	if err != nil {
		// A missing resource definition means the snapshot is already gone.
		if nil404(err) == nil {
			return nil
		}

		return fmt.Errorf("failed to remove snapshot: %w", err)
	}

	deleteOpts := &lapi.SnapshotDeleteOpts{
		// Delete the resource definition along with its last snapshot, without a client-side
		// check-then-delete race.
		DeleteEmptyResourceDefinition: true,
	}

	err = s.client.Resources.DeleteSnapshot(ctx, snap.SourceName, snap.SnapshotName, deleteOpts)
	if errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailInUse)) && !s.cbtSessionInUse(snap) {
		// Another replica or the LINSTOR client may have left a CBT session
		// open. A 404 means that something else uses the snapshot.
		switch ferr := s.finishCbtSession(ctx, snap); {
		case ferr == nil:
			log.Warn("finished a CBT session left open on the snapshot")

			err = s.client.Resources.DeleteSnapshot(ctx, snap.SourceName, snap.SnapshotName, deleteOpts)
		case nil404(ferr) != nil:
			log.WithError(ferr).Warn("failed to finish CBT session on the snapshot")
		}
	}

	if nil404(err) != nil {
		return fmt.Errorf("failed to remove snapshot: %w", err)
	}

	if key := linstor.PropertyCbtBasePrefix + snap.SnapshotName; rDef.Props[key] != "" {
		// Gone with the resource definition if this was its last snapshot. The
		// snapshot is deleted either way, and a retry would not get here again.
		err = s.client.ResourceDefinitions.Modify(ctx, snap.SourceName, lapi.GenericPropsModify{DeleteProps: []string{key}})
		if nil404(err) != nil {
			log.WithError(err).Warn("failed to remove the CBT base of the snapshot, continuing")
		}
	}

	err = s.deleteResourceGroupIfUnused(ctx, rDef.ResourceGroupName)
	if err != nil {
		return fmt.Errorf("failed to remove resource group: %w", err)
	}

	return nil
}

func (s *Linstor) DeleteTemporarySnapshotID(ctx context.Context, id string, snapParams *volume.SnapshotParameters) error {
	if snapParams.Type != volume.SnapshotTypeLinstor {
		return nil
	}

	err := s.client.KeyValueStore.CreateOrModify(ctx, linstor.LinstorBackupKVName, lapi.GenericPropsModify{
		DeleteProps: []string{id},
	})

	return nil404(err)
}

// VolFromSnap creates the volume using the data contained within the snapshot.
func (s *Linstor) VolFromSnap(ctx context.Context, snap *volume.Snapshot, vol *volume.Info, params *volume.Parameters, snapParams *volume.SnapshotParameters, topologies *csi.TopologyRequirement) error {
	logger := s.log.WithFields(logrus.Fields{
		"volume":   fmt.Sprintf("%+v", vol),
		"snapshot": fmt.Sprintf("%+v", snap),
	})

	logger.Debug("find requisite nodes")

	nodes, err := s.client.GetAllTopologyNodes(ctx, params.AllowRemoteVolumeAccess, topologies.GetRequisite())
	if err != nil {
		return err
	}

	logger.Debug("sort nodes by preference")

	preferredNodes, err := s.SortByPreferred(ctx, nodes, params.AllowRemoteVolumeAccess, topologies.GetPreferred())
	if err != nil {
		return err
	}

	preferredNodes = s.schedulableFirst(ctx, preferredNodes)

	logger.Debug("reconcile resource group from storage class")

	rGroup, err := s.reconcileResourceGroup(ctx, params)
	if err != nil {
		return err
	}

	logger.Debug("reconcile resource definition for volume")

	rDef, err := s.reconcileResourceDefinition(ctx, vol.ResourceName, rGroup.Name)
	if err != nil {
		return err
	}

	logger.Debug("reconcile snapshot")

	err = s.reconcileSnapshot(ctx, snap.SnapshotId, preferredNodes, params.StoragePools)
	if err != nil {
		return err
	}

	logger.Debug("reconcile volume definition from snapshot")

	err = s.reconcileSnapshotVolumeDefinitions(ctx, snap, rDef.Name)
	if err != nil {
		return err
	}

	logger.Debug("reconcile resources from snapshot")

	err = s.reconcileSnapshotResources(ctx, snap, rDef.Name, preferredNodes)
	if err != nil {
		return err
	}

	logger.Debug("wait for snapshot restore to finish")

	err = s.waitSnapshotResourcesRestored(ctx, rDef.Name)
	if err != nil {
		return err
	}

	logger.Debug("reconcile volume definition from request (may expand volume)")

	err = s.reconcileVolumeDefinition(ctx, vol, params.FSOpts)
	if err != nil {
		return err
	}

	logger.Debug("reconcile resource placement after restore")

	err = s.reconcileResourcePlacement(ctx, vol, params, topologies)
	if err != nil {
		return err
	}

	logger.Debug("reconcile extra properties")

	err = s.reconcileInheritedProperties(ctx, vol)
	if err != nil {
		logger.Debugf("reconcile extra properties failed: %v", err)
		return err
	}

	if snap.Remote != "" && snapParams != nil && snapParams.DeleteLocal {
		logger.Info("deleting local copy of backup")

		// Remember the resource group: the snapshot delete may remove the empty resource
		// definition along with the snapshot.
		srcDef, err := s.client.ResourceDefinitions.Get(ctx, snap.SourceName)
		if err != nil {
			logger.WithError(err).Warn("looking up local RD of backup failed")
		} else {
			err = s.client.Resources.DeleteSnapshot(ctx, snap.SourceName, snap.SnapshotName, &lapi.SnapshotDeleteOpts{
				DeleteEmptyResourceDefinition: true,
			})
			if err != nil {
				logger.WithError(err).Warn("deleting local copy of backup failed")
			}

			err = s.deleteResourceGroupIfUnused(ctx, srcDef.ResourceGroupName)
			if err != nil {
				logger.WithError(err).Warn("deleting local RG of backup failed")
			}
		}
	}

	logger.Debug("success")
	return nil
}

// reconcileSnapshot ensures that the snapshot exists on a node in the cluster.
func (s *Linstor) reconcileSnapshot(ctx context.Context, snapId volume.SnapshotId, nodes, targetPools []string) error {
	logger := s.log.WithField("snapshot", snapId)

	logger.Debug("checking for existing local snapshot")

	snap, err := s.client.Resources.GetSnapshot(ctx, snapId.SourceName, snapId.SnapshotName)
	if nil404(err) != nil {
		return fmt.Errorf("failed to check for presence of local snapshot '%s': %w", snapId, err)
	}

	if err == nil {
		return s.waitLocalSnapshotSuccessful(ctx, &snap)
	}

	logger.Debug("no local snapshot present, search backups")

	info, err := s.findBackupInfo(ctx, snapId)
	if err != nil {
		return fmt.Errorf("failed to check for presence of remote snapshot '%s': %w", snapId, err)
	}

	if info == nil {
		return fmt.Errorf("snapshot '%s' not found", snapId)
	}

	sourcePool := info.Storpools[0].TargetName

	var renameCandidates []string
	if len(targetPools) == 0 || slices.Contains(targetPools, sourcePool) {
		renameCandidates = []string{sourcePool}
	} else {
		renameCandidates = targetPools
	}

outer:
	for _, node := range nodes {
		for _, targetPool := range renameCandidates {
			var rename map[string]string
			if sourcePool != targetPool {
				rename = map[string]string{sourcePool: targetPool}
			}

			err = s.client.Backup.Restore(ctx, snapId.Remote, lapi.BackupRestoreRequest{
				LastBackup:    info.Latest,
				SrcRscName:    info.Rsc,
				SrcSnapName:   info.Snap,
				NodeName:      node,
				DownloadOnly:  true,
				StorPoolMap:   rename,
				TargetRscName: info.Rsc,
			})
			if err == nil {
				break outer
			}

			logger.WithError(err).WithField("node", node).Info("failed to restore backup to node")
		}
	}

	if err != nil {
		return fmt.Errorf("failed to restore backup to any node (%v), last error: %w", nodes, err)
	}

	snap, err = s.client.Resources.GetSnapshot(ctx, snapId.SourceName, snapId.SnapshotName)
	if nil404(err) != nil {
		return fmt.Errorf("failed to check for presence of restored snapshot: %w", err)
	}

	return s.waitLocalSnapshotSuccessful(ctx, &snap)
}

func (s *Linstor) waitLocalSnapshotSuccessful(ctx context.Context, snap *lapi.Snapshot) error {
	logger := s.log.WithField("snap", snap.Name)

	for {
		_, ready, err := GetSnapshotRemoteAndReadiness(snap)
		if err != nil {
			return fmt.Errorf("failed to wait for snapshot success: %w", err)
		}

		if ready {
			logger.Debug("local snapshot present and ready, nothing to do")
			return nil
		}

		logger.Debug("local snapshot present but not ready, wait 5 seconds")

		time.Sleep(5 * time.Second)

		updatedSnap, err := s.client.Resources.GetSnapshot(ctx, snap.ResourceName, snap.Name)
		if err != nil {
			return fmt.Errorf("failed to wait for snapshot success: %w", err)
		}

		snap = &updatedSnap
	}
}

func (s *Linstor) findBackupInfo(ctx context.Context, snapId volume.SnapshotId) (*lapi.BackupInfo, error) {
	info, err := s.client.Backup.Info(ctx, snapId.Remote, lapi.BackupInfoRequest{SrcRscName: snapId.SourceName, SrcSnapName: snapId.SnapshotName})
	if nil404(err) != nil {
		return nil, fmt.Errorf("failed to check remote '%s' for presence of snapshot '%s'", snapId.Remote, snapId)
	}

	if info == nil {
		return nil, nil
	}

	if len(info.Storpools) < 1 {
		return nil, fmt.Errorf("backup has no associated storage pool information")
	}

	return info, nil
}

func (s *Linstor) reconcileSnapshotVolumeDefinitions(ctx context.Context, snapshot *volume.Snapshot, targetRD string) error {
	logger := s.log.WithFields(logrus.Fields{"snapshot": snapshot, "target": targetRD})

	logger.Debug("checking for existing volume definitions")
	vdefs, err := s.client.ResourceDefinitions.GetVolumeDefinitions(ctx, targetRD)
	if err != nil {
		return fmt.Errorf("could not fetch volume definitions: %w", err)
	}

	if len(vdefs) == 0 {
		logger.Debug("restoring volume definitions from snapshot")

		restoreConf := lapi.SnapshotRestore{ToResource: targetRD}

		err := s.client.Resources.RestoreVolumeDefinitionSnapshot(ctx, snapshot.SourceName, snapshot.SnapshotName, restoreConf)
		if errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailExistsVlmDfn)) {
			// A concurrent restore already created them; nothing left to do.
			return nil
		}

		if err != nil {
			return fmt.Errorf("could not restore volume definitions: %w", err)
		}
	}

	return nil
}

func (s *Linstor) reconcileSnapshotResources(ctx context.Context, snapshot *volume.Snapshot, targetRD string, preferredNodes []string) error {
	logger := s.log.WithFields(logrus.Fields{"snapshot": snapshot, "target": targetRD})

	logger.Debug("checking for existing resources")
	resources, err := s.client.Resources.GetAll(ctx, targetRD)
	if err != nil {
		return fmt.Errorf("could not fetch resources: %w", err)
	}

	if len(resources) != 0 {
		logger.Debug("resource already exists, skipping restore")
		return nil
	}

	logger.Debug("checking where the snapshot is deployed")

	snap, err := s.client.Resources.GetSnapshot(ctx, snapshot.SourceName, snapshot.SnapshotName)
	if err != nil {
		return fmt.Errorf("could not check existing snapshots: %w", err)
	}

	if len(snap.Nodes) == 0 {
		return fmt.Errorf("snapshot '%s' not deployed on any node", snap.Name)
	}

	var available []string

	for _, snapNode := range snap.Nodes {
		if err := s.NodeAvailable(ctx, snapNode); err != nil {
			logger.WithField("selected node candidate", snapNode).WithError(err).Debug("node is not available")
			continue
		}

		available = append(available, snapNode)
	}

	// Cordoned nodes also come last when none of preferredNodes holds the snapshot.
	selectedNode := selectRestoreNode(s.schedulableFirst(ctx, available), preferredNodes)
	if selectedNode == "" {
		return fmt.Errorf("no node [%s] available for snapshot '%s'", strings.Join(snap.Nodes, ","), snap.Name)
	}

	logger.WithField("selected node", selectedNode).Debug("restoring snapshot on one node")

	restoreConf := lapi.SnapshotRestore{ToResource: targetRD, Nodes: []string{selectedNode}}

	err = s.client.Resources.RestoreSnapshot(ctx, snapshot.SourceName, snapshot.SnapshotName, restoreConf)
	if errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailExistsRsc)) {
		// A concurrent restore already created the resource; nothing left to do.
		return nil
	}

	if err != nil {
		return fmt.Errorf("could not restore resources: %w", err)
	}

	return nil
}

// selectRestoreNode returns the first node of preferredNodes that holds the snapshot, or the first available node
// if none of them does.
func selectRestoreNode(available, preferredNodes []string) string {
	for _, node := range preferredNodes {
		if slices.Contains(available, node) {
			return node
		}
	}

	if len(available) > 0 {
		return available[0]
	}

	return ""
}

// schedulableFirst moves the nodes on which no new pod can be scheduled to the end of nodes, keeping the order
// otherwise.
func (s *Linstor) schedulableFirst(ctx context.Context, nodes []string) []string {
	var schedulable, unschedulable []string

	for _, node := range nodes {
		ok, err := s.nodeSchedulable(ctx, node)
		if err != nil {
			s.log.WithField("node", node).WithError(err).Warn("could not check if node is cordoned, assuming it is not")
		}

		if ok {
			schedulable = append(schedulable, node)
		} else {
			unschedulable = append(unschedulable, node)
		}
	}

	return append(schedulable, unschedulable...)
}

// waitSnapshotResourcesRestored waits until no resource of targetRD is still being restored from a snapshot.
// A retried CreateVolume finds the resource already present while the satellite may still be copying data.
func (s *Linstor) waitSnapshotResourcesRestored(ctx context.Context, targetRD string) error {
	logger := s.log.WithField("target", targetRD)

	for {
		resources, err := s.client.Resources.GetAll(ctx, targetRD)
		if err != nil {
			return fmt.Errorf("could not fetch resources: %w", err)
		}

		restoring := slices.ContainsFunc(resources, func(r lapi.Resource) bool {
			return slices.Contains(r.Flags, lapiconsts.FlagRestoreFromSnapshot)
		})
		if !restoring {
			return nil
		}

		logger.Debug("snapshot restore in progress, waiting")

		if err := s.waitPollInterval(ctx); err != nil {
			return fmt.Errorf("waiting for snapshot restore of '%s': %w", targetRD, err)
		}
	}
}

// waitPollInterval waits for the poll interval, returning early with the context error once the request ends.
func (s *Linstor) waitPollInterval(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.pollInterval):
		return nil
	}
}

func (s *Linstor) fallbackNameUUIDNew() string {
	return s.fallbackPrefix + uuid.New()
}

// Reconcile a ResourceGroup based on the values passed to the StorageClass
func (s *Linstor) reconcileResourceGroup(ctx context.Context, params *volume.Parameters) (*lapi.ResourceGroup, error) {
	logger := s.log.WithFields(logrus.Fields{
		"params": params,
	})

	rgName := params.ResourceGroup
	if rgName == "" {
		logger.Warn("Storage Class without 'resourceGroup'. Retire this SC now!")
		rgName = s.fallbackNameUUIDNew()
	}

	// does the RG already exist?
	rg, err := s.client.ResourceGroups.Get(ctx, rgName)
	if errors.Is(err, lapi.NotFoundError) {
		// just create the minimal RG, we sync all the props then anyways.
		resourceGroup := lapi.ResourceGroup{
			Name:         rgName,
			Props:        make(map[string]string),
			SelectFilter: lapi.AutoSelectFilter{},
		}

		// A concurrent CreateVolume may have created it first.
		if err := s.client.ResourceGroups.Create(ctx, resourceGroup); err != nil && !errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailExistsRscGrp)) {
			return nil, err
		}

		rg, err = s.client.ResourceGroups.Get(ctx, rgName)
		if err != nil {
			return nil, err
		}
	}

	rgModify, changed, err := params.ToResourceGroupModify(&rg)
	if err != nil {
		return nil, err
	}

	if changed {
		err := s.client.ResourceGroups.Modify(ctx, rgName, rgModify)
		if err != nil {
			return nil, err
		}
	}

	rg, err = s.client.ResourceGroups.Get(ctx, rgName)
	if err != nil {
		return nil, err
	}

	return &rg, nil
}

func (s *Linstor) reconcileResourceDefinition(ctx context.Context, rdName, rgName string) (*lapi.ResourceDefinition, error) {
	logger := s.log.WithFields(logrus.Fields{
		"volume": rdName,
	})
	logger.Info("reconcile resource definition for volume")

	logger.Debugf("check if resource definition already exists")

	rd, err := s.client.ResourceDefinitions.Get(ctx, rdName)
	if errors.Is(err, lapi.NotFoundError) {
		logger.Debugf("resource definition does not exist, create now")

		rdCreate := lapi.ResourceDefinitionCreate{
			ResourceDefinition: lapi.ResourceDefinition{
				Name:              rdName,
				ResourceGroupName: rgName,
			},
		}

		// A concurrent CreateVolume may have created it first.
		err = s.client.ResourceDefinitions.Create(ctx, rdCreate)
		if err != nil && !errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailExistsRscDfn)) {
			return nil, err
		}

		rd, err = s.client.ResourceDefinitions.Get(ctx, rdName)
	}

	if err != nil {
		return nil, err
	}

	if slices.Contains(rd.Flags, lapiconsts.FlagDelete) {
		return nil, &DeleteInProgressError{
			Operation: "reconcile resource definition",
			Kind:      "resource definition",
			Name:      rdName,
		}
	}

	// A resource definition's resource group is fixed at creation, so an existing one under a different group
	// means a member's StorageClass differs from the group's — reject rather than silently absorb it.
	if rd.ResourceGroupName != rgName {
		return nil, &ResourceGroupConflictError{Resource: rdName, Existing: rd.ResourceGroupName, Wanted: rgName}
	}

	return &rd, nil
}

func (s *Linstor) reconcileVolumeDefinition(ctx context.Context, info *volume.Info, mkfsOpts string) error {
	logger := s.log.WithFields(logrus.Fields{
		"volume": info.ID,
	})
	logger.Info("reconcile volume definition for volume")

	for vn, size := range info.DeviceBytes {
		expectedSizeKiB := uint64(size / KiB)

		logger.Debug("check if volume definition already exists")

		vDef, err := s.client.ResourceDefinitions.GetVolumeDefinition(ctx, info.ResourceName, vn)
		if errors.Is(err, lapi.NotFoundError) {
			props := fileSystemProps(info.FsType, mkfsOpts)

			vdCreate := lapi.VolumeDefinitionCreate{
				VolumeDefinition: lapi.VolumeDefinition{
					VolumeNumber: ptr.To(int32(vn)),
					SizeKib:      expectedSizeKiB,
					Props:        props,
				},
			}

			// A concurrent CreateVolume may have created it first.
			err = s.client.ResourceDefinitions.CreateVolumeDefinition(ctx, info.ResourceName, vdCreate)
			if err != nil && !errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailExistsVlmDfn)) {
				return err
			}

			vDef, err = s.client.ResourceDefinitions.GetVolumeDefinition(ctx, info.ResourceName, vn)
		}

		if err != nil {
			return err
		}

		var modify lapi.VolumeDefinitionModify

		// We don't support shrinking. This is mostly covered by the provisioner, but with backups there may be
		// edge cases where the "no shrinking" rule cannot be enforced. So we only allow volume growth here.
		if vDef.SizeKib < expectedSizeKiB {
			modify.SizeKib = expectedSizeKiB
		}

		// A volume definition created by restoring a snapshot or cloning another volume carries the properties of
		// the source, so a block volume made from a file system volume would keep its file system properties.
		modify.DeleteProps = staleFileSystemProps(info.FsType, vDef.Props)

		if modify.SizeKib != 0 || len(modify.DeleteProps) != 0 {
			err := s.client.ResourceDefinitions.ModifyVolumeDefinition(ctx, info.ResourceName, vn, modify)
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (s *Linstor) reconcileResourcePlacement(ctx context.Context, vol *volume.Info, params *volume.Parameters, topologies *csi.TopologyRequirement) error {
	logger := s.log.WithFields(logrus.Fields{
		"volume": vol.ID,
	})
	logger.Info("reconcile resource placement for volume")

	// Luckily for us, all the resource schedulers are idempotent
	volumeScheduler, err := s.schedulerByPlacementPolicy(params.PlacementPolicy)
	if err != nil {
		return err
	}

	err = volumeScheduler.Create(ctx, vol.ResourceName, params, topologies)
	if err != nil {
		return err
	}

	return nil
}

// FindSnapsByID searches the snapshot in the backend
func (s *Linstor) FindSnapsByID(ctx context.Context, id string) ([]*volume.Snapshot, error) {
	snapshotId, err := volume.ParseSnapshotId(id)
	if err != nil {
		return nil, fmt.Errorf("failed to parse snapshot ID '%s' as url: %w", id, err)
	}

	if snapshotId.Type == volume.SnapshotTypeUnknown {
		return s.findInProgressOrLegacySnaps(ctx, id)
	}

	var snaps []*volume.Snapshot

	switch snapshotId.Type {
	case volume.SnapshotTypeInCluster, volume.SnapshotTypeLinstor:
		lsnap, err := s.client.Resources.GetSnapshot(ctx, snapshotId.SourceName, snapshotId.SnapshotName)
		if err != nil {
			// Report not found as no error
			return nil, nil404(err)
		}

		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnap)
		if err != nil {
			return nil, err
		}

		for _, snap := range csiSnaps {
			if snap.VolumeNumber == snapshotId.VolumeNumber {
				snap.Type = snapshotId.Type
				return []*volume.Snapshot{snap}, nil
			}
		}
	case volume.SnapshotTypeS3:
		snaps, err = s.findS3Backup(ctx, snapshotId)
		if err != nil {
			return nil, err
		}

	default:
		// Either, snapshot is not ready yet, or it is a "legacy" snapshot where we did not have this logic yet.
		return nil, nil
	}

	return snaps, nil
}

type BackupWithRemote struct {
	lapi.Backup
	Remote string
}

// findInProgressOrLegacySnaps finds either an in-progress snapshot, or a "legacy" snapshot from before we had additional
// information in the snapshot ID.
// 1. Check for a local snapshot with matching ID
// 2. Check if it's an in-progress L2L snapshot by checking the ID mapping KV
// 3. Check all configured remote for a matching backup
func (s *Linstor) findInProgressOrLegacySnaps(ctx context.Context, id string) ([]*volume.Snapshot, error) {
	log := s.log.WithField("id", id)

	log.Debug("getting snapshot view")

	// LINSTOR currently does not support fetching a specific snapshot directly. You would need the resource definition
	// for that, which is not available at this stage
	lsnaps, err := s.client.Resources.GetSnapshotView(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to find snapshots: %w", err)
	}

	lsnaps = slices.DeleteFunc(lsnaps, func(snapshot lapi.Snapshot) bool {
		return snapshot.Name != id
	})

	detectedRemotes := false
	snaps := make([]*volume.Snapshot, 0, len(lsnaps))

	for i := range lsnaps {
		log.WithField("snapshot", lsnaps[i]).Debug("found snapshot with matching id")

		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnaps[i])
		if err != nil {
			return nil, err
		}

		detectedRemotes = detectedRemotes || slices.ContainsFunc(csiSnaps, func(snapshot *volume.Snapshot) bool {
			return snapshot.Remote != ""
		})

		snaps = append(snaps, csiSnaps...)
	}

	if detectedRemotes {
		remotes, err := s.client.Remote.GetAll(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch remotes: %w", err)
		}

		for _, snap := range snaps {
			SetSnapshotType(&snap.SnapshotId, remotes)
		}
	}

	if len(snaps) > 0 {
		return snaps, nil
	}

	log.Debug("no snapshot matching id found, trying LINSTOR backups")

	kv, err := s.client.KeyValueStore.Get(ctx, linstor.LinstorBackupKVName)
	if nil404(err) != nil {
		return nil, fmt.Errorf("failed to list snapshot properties: %w", err)
	}

	if kv != nil && kv.Props[id] != "" {
		log.WithField("snapshot property", kv.Props[id]).Debug("found snapshot property")

		parts := strings.SplitN(kv.Props[id], "/", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("failed to parse snapshot property: %s", kv.Props[id])
		}

		lsnap, err := s.client.Resources.GetSnapshot(ctx, parts[0], parts[1])
		if err != nil {
			return nil, fmt.Errorf("failed to find snapshot: %w", err)
		}

		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnap)
		if err != nil {
			return nil, fmt.Errorf("failed to parse LINSTOR snapshot: %w", err)
		}

		for i := range csiSnaps {
			csiSnaps[i].Type = volume.SnapshotTypeLinstor
		}

		return csiSnaps, nil
	}

	log.Debug("no snapshot matching id found, trying S3 backups")

	remotes, err := s.client.Remote.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch remotes: %w", err)
	}

	for _, remote := range remotes.S3Remotes {
		snaps, err := s.findS3BackupInRemote(ctx, remote.RemoteName, "", id)
		if err != nil {
			return nil, fmt.Errorf("failed to check S3 remote: %w", err)
		}

		if len(snaps) > 0 {
			return snaps, nil
		}
	}

	log.Debug("no snapshot matching id found in S3 backups")

	return nil, nil
}

// findS3Backup returns snapshots matching the given S3 snapshot ID.
//
// It will search for the snapshot in the following order:
// * an existing local copies
// * a backup in the indicated remote
// * a matching backup in any of the other configured S3 remotes
//
// Test last step is necessary as we might not be running on the same cluster where the snapshot ID was created, and
// the remotes might be named differently. This used to work in setups with legacy snapshot IDs, and we still want to
// support that.
func (s *Linstor) findS3Backup(ctx context.Context, snapshotId *volume.SnapshotId) ([]*volume.Snapshot, error) {
	log := s.log.WithField("id", snapshotId)
	log.Debug("Searching for local copy of S3 backup")

	lsnap, err := s.client.Resources.GetSnapshot(ctx, snapshotId.SourceName, snapshotId.SnapshotName)
	if err == nil {
		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnap)
		if err != nil {
			return nil, err
		}

		for _, snap := range csiSnaps {
			if snap.VolumeNumber == snapshotId.VolumeNumber {
				snap.Type = volume.SnapshotTypeS3
				return []*volume.Snapshot{snap}, nil
			}
		}

		// Snapshot exists but not with this volume number
		return nil, nil
	}

	log.WithError(err).Debug("No local copy of S3 backup, search named remote")

	snaps, err := s.findS3BackupInRemote(ctx, snapshotId.Remote, snapshotId.SourceName, snapshotId.SnapshotName)
	if err != nil {
		return nil, fmt.Errorf("failed to check named S3 remote: %w", err)
	}

	if len(snaps) > 0 {
		return snaps, nil
	}

	log.Debug("No S3 backup in named remote, searching all other remotes")

	remotes, err := s.client.Remote.GetAllS3(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch remotes: %w", err)
	}

	for _, remote := range remotes {
		if remote.RemoteName == snapshotId.Remote {
			// already checked
			continue
		}

		snaps, err := s.findS3BackupInRemote(ctx, remote.RemoteName, snapshotId.SourceName, snapshotId.SnapshotName)
		if err != nil {
			return nil, fmt.Errorf("failed to check S3 remote: %w", err)
		}

		if len(snaps) > 0 {
			return snaps, nil
		}
	}

	log.Debug("No S3 backup in any remote")

	return nil, nil
}

func (s *Linstor) findS3BackupInRemote(ctx context.Context, remote, srcRsc, snapName string) ([]*volume.Snapshot, error) {
	log := s.log.WithField("remote", remote).WithField("srcRsc", srcRsc).WithField("snapName", snapName)
	log.Debug("listing backups in remote")

	info, err := s.client.Backup.GetAll(ctx, remote, "", snapName)
	if nil404(err) != nil {
		return nil, fmt.Errorf("failed to check remote '%s' for backups of id '%s': %w", remote, snapName, err)
	}

	if info == nil {
		log.Debug("no matching backup in remote")
		return nil, nil
	}

	bMap := info.Linstor

	// nolint:gocritic
	for _, backup := range bMap {
		if srcRsc != "" && backup.OriginRsc != srcRsc {
			log.WithField("backup", backup.Id).Trace("skipping backup with wrong resource name")
			continue
		}

		if backup.OriginSnap != snapName {
			log.WithField("backup", backup.Id).Trace("skipping backup with wrong snapshot name")
			continue
		}

		if len(backup.Vlms) != 1 {
			log.WithField("backup", backup.Id).Trace("skipping backup with wrong number of volumes")
			continue
		}

		if backup.StartTimestamp == nil {
			log.WithField("backup", backup.Id).Trace("skipping backup without start time")
			continue
		}

		return []*volume.Snapshot{{
			SnapshotId: volume.SnapshotId{
				Type:         volume.SnapshotTypeS3,
				Remote:       remote,
				SourceName:   backup.OriginRsc,
				SnapshotName: backup.OriginSnap,
			},
			CreationTime: backup.StartTimestamp.Time,
			ReadyToUse:   backup.Restorable,
		}}, nil
	}

	log.Debug("no matching backup in remote")

	return nil, nil
}

func (s *Linstor) FindSnapsBySource(ctx context.Context, sourceVol *volume.Info, start, limit int) ([]*volume.Snapshot, error) {
	log := s.log.WithFields(logrus.Fields{"start": start, "limit": limit, "sourceVol": sourceVol})

	log.Debug("fetching snapshots for resource definition")

	// Page after filtering: snapshots that fail to convert or don't include the source volume would otherwise
	// make a page come back short, which ListSnapshots treats as the last page.
	snaps, err := s.client.Resources.GetSnapshots(ctx, sourceVol.ResourceName)
	if nil404(err) != nil {
		return nil, fmt.Errorf("failed to fetch list of snapshots: %w", err)
	}

	var result []*volume.Snapshot
	for _, lsnap := range snaps {
		log := log.WithField("snap", lsnap)

		log.Debug("converting LINSTOR to CSI snapshot")

		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnap)
		if err != nil {
			log.WithError(err).Warn("failed to convert LINSTOR to CSI snapshot, skipping...")
			continue
		}

		for _, csiSnap := range csiSnaps {
			if csiSnap.VolumeNumber == sourceVol.VolumeNumber {
				result = append(result, csiSnap)
			}
		}
	}

	if start > 0 {
		result = result[min(len(result), start):]
	}

	if limit > 0 {
		result = result[:min(len(result), limit)]
	}

	return result, nil
}

// ListSnaps returns list of snapshots available in the cluster, including those available in remote (S3) locations
// This currently assumes all snapshots have just one relevant volume number 0.
func (s *Linstor) ListSnaps(ctx context.Context, start, limit int) ([]*volume.Snapshot, error) {
	log := s.log.WithFields(logrus.Fields{"start": start, "limit": limit})

	log.Debug("getting snapshot view")

	remotes, err := s.client.Remote.GetAll(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list available s3 remotes: %w", err)
	}

	snaps, err := s.client.Resources.GetSnapshotView(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch list of snapshots: %w", err)
	}

	log.WithField("snaps", snaps).Trace("got snapshots")

	foundIds := make(map[string]*volume.Snapshot)
	// IDs of in-cluster snapshots that are being (or were) uploaded to a remote. These win over the backup
	// with the same ID, since they know the size and whether the upload finished.
	uploadSources := make(map[string]bool)

	for _, lsnap := range snaps {
		log := log.WithField("snap", lsnap)

		log.Debug("converting LINSTOR to CSI snapshot")

		csiSnaps, err := linstorSnapshotToCSISnapshots(&lsnap)
		if err != nil {
			log.WithError(err).Warn("failed to convert LINSTOR to CSI snapshot, skipping...")
			continue
		}

		isUploadSource := hasBackupSourceProps(&lsnap)

		for _, csiSnap := range csiSnaps {
			SetSnapshotType(&csiSnap.SnapshotId, remotes)
			foundIds[csiSnap.String()] = csiSnap

			if isUploadSource {
				uploadSources[csiSnap.String()] = true
			}
		}
	}

	log.Debug("getting snapshots from remotes")

	for i := range remotes.S3Remotes {
		log := log.WithField("remote", remotes.S3Remotes[i].RemoteName)
		log.Debug("listing backups from remote")

		list, err := s.client.Backup.GetAll(ctx, remotes.S3Remotes[i].RemoteName, "", "")
		if err != nil {
			return nil, fmt.Errorf("failed to list backups in remote '%s': %w", remotes.S3Remotes[i].RemoteName, err)
		}

		if list == nil {
			continue
		}

		bMap := list.Linstor

		for k := range bMap {
			if len(bMap[k].Vlms) != 1 {
				log.WithField("backup", bMap[k].Id).Trace("skipping backup with wrong number of volumes")
				continue
			}

			if bMap[k].StartTimestamp == nil {
				log.WithField("backup", bMap[k].Id).Trace("skipping backup without start time")
				continue
			}

			snap := volume.Snapshot{
				SnapshotId: volume.SnapshotId{
					Type:         volume.SnapshotTypeS3,
					Remote:       remotes.S3Remotes[i].RemoteName,
					SourceName:   bMap[k].OriginRsc,
					SnapshotName: bMap[k].OriginSnap,
				},
				CreationTime: bMap[k].StartTimestamp.Time,
				// Same condition as findS3BackupInRemote: a backup still being shipped, one that failed, or an
				// incremental backup whose base is gone can't be restored.
				ReadyToUse: bMap[k].Restorable,
				// At this point, we don't know the size of the snapshot, that would require a separate REST call,
				// which we skip for performance reasons. This field is optional.
				SizeBytes: 0,
			}

			// A snapshot being uploaded has the same ID as its backup. Keep what the cluster reports for it.
			// A snapshot being downloaded from this backup also has the same ID, but there the backup
			// is complete, so the backup entry replaces it.
			if uploadSources[snap.String()] {
				log.WithField("backup", bMap[k].Id).Trace("skipping backup of snapshot in cluster")
				continue
			}

			foundIds[snap.String()] = &snap
		}
	}

	result := slices.SortedFunc(maps.Values(foundIds), func(a *volume.Snapshot, b *volume.Snapshot) int {
		return cmp.Compare(a.String(), b.String())
	})

	if start > 0 {
		result = result[min(len(result), start):]
	}

	if limit > 0 {
		result = result[:min(len(result), limit)]
	}

	return result, nil
}

func linstorSnapshotToCSISnapshots(lsnap *lapi.Snapshot) ([]*volume.Snapshot, error) {
	if len(lsnap.Snapshots) == 0 {
		return nil, fmt.Errorf("missing snapshots")
	}

	if slices.Contains(lsnap.Flags, lapiconsts.FlagDelete) {
		return nil, &DeleteInProgressError{
			Operation: "csi snapshot from linstor",
			Kind:      "snapshot",
			Name:      lsnap.Name,
		}
	}

	remote, ready, err := GetSnapshotRemoteAndReadiness(lsnap)
	if err != nil {
		return nil, fmt.Errorf("failed to get snapshot status: %w", err)
	}

	failed := slices.Contains(lsnap.Flags, lapiconsts.FlagFailedDisconnect) || slices.Contains(lsnap.Flags, lapiconsts.FlagFailedDeployment)

	creationTimeMicroSecs := lsnap.Snapshots[0].CreateTimestamp
	if creationTimeMicroSecs == nil {
		// Some failed snapshots do not show any time values, set a default value.
		creationTimeMicroSecs = &lapi.TimeStampMs{}
	}

	var snaps []*volume.Snapshot

	for _, vd := range lsnap.VolumeDefinitions {
		snapSizeBytes := int64(vd.SizeKib) * KiB

		if vd.VolumeNumber != 0 && vd.VolumeDefinitionProps[linstor.PropertyCSIVolumeName] == "" {
			// This VD is neither a regular volume snapshot (VN 0), nor a consistency group snapshot, skipping
			continue
		}

		partOfConsistencyGroup := vd.VolumeDefinitionProps[linstor.PropertyCSIVolumeName] != ""
		snaps = append(snaps, &volume.Snapshot{
			SnapshotId: volume.SnapshotId{
				Remote:       remote,
				SourceName:   lsnap.ResourceName,
				VolumeNumber: int(vd.VolumeNumber),
				SnapshotName: lsnap.Name,
			},
			CreationTime:           creationTimeMicroSecs.Time,
			SizeBytes:              snapSizeBytes,
			Failed:                 failed,
			ReadyToUse:             ready,
			PartOfConsistencyGroup: partOfConsistencyGroup,
		})
	}

	if len(snaps) == 0 {
		return nil, fmt.Errorf("missing snapshots")
	}

	return snaps, nil
}

// NodeAvailable makes sure that LINSTOR considers that the node is in an ONLINE
// state.
func (s *Linstor) NodeAvailable(ctx context.Context, node string) error {
	n, err := s.client.Nodes.Get(ctx, node)
	if err != nil {
		return err
	}

	if n.ConnectionStatus != "ONLINE" {
		return fmt.Errorf("node %s", n.ConnectionStatus)
	}

	return nil
}

// FindAssignmentOnNode returns a pointer to a volume.Assignment for a given node.
func (s *Linstor) FindAssignmentOnNode(ctx context.Context, id volume.ID, node string) (*volume.Assignment, error) {
	s.log.WithFields(logrus.Fields{
		"volume":     id,
		"targetNode": node,
	}).Debug("getting assignment info")

	linVol, err := s.client.Resources.GetVolume(ctx, id.ResourceName, node, id.VolumeNumber)
	if err != nil {
		return nil, nil404(err)
	}

	va := &volume.Assignment{
		Node: node,
		Path: linVol.DevicePath,
	}

	s.log.WithFields(logrus.Fields{
		"volumeAssignment": fmt.Sprintf("%+v", va),
	}).Debug("found assignment info")

	return va, nil
}

// GetVolumeHealthIssue returns the health issue of the given volume, if any.
func (s *Linstor) GetVolumeHealthIssue(ctx context.Context, id volume.ID) (*volume.HealthIssue, error) {
	s.log.WithFields(logrus.Fields{
		"volume": id,
	}).Debug("getting resource health")

	ress, err := s.client.Resources.GetResourceView(ctx, &lapi.ListOpts{Resource: []string{id.ResourceName}})
	if err != nil {
		return nil, fmt.Errorf("failed to list resources for '%s': %w", id.ResourceName, err)
	}

	return HealthIssueFromResource(ress), nil
}

// SetSnapshotType tries to set the snapshot type based on the remote name.
// If there is no remote name, it's a local snapshot, if the remote name is an S3 remote, it's an S3 snapshot, etc...
// If the remote is unknown, we treat it as a local snapshot.
func SetSnapshotType(snapId *volume.SnapshotId, remotes lapi.RemoteList) {
	switch {
	case snapId.Remote == "":
		snapId.Type = volume.SnapshotTypeInCluster
	case slices.ContainsFunc(remotes.LinstorRemotes, func(remote lapi.LinstorRemote) bool {
		return remote.RemoteName == snapId.Remote
	}):
		snapId.Type = volume.SnapshotTypeLinstor
	case slices.ContainsFunc(remotes.S3Remotes, func(remote lapi.S3Remote) bool {
		return remote.RemoteName == snapId.Remote
	}):
		snapId.Type = volume.SnapshotTypeS3
	default:
		snapId.Remote = ""
		snapId.Type = volume.SnapshotTypeInCluster
	}
}

// hasBackupSourceProps reports whether the snapshot is the source of an upload to a remote (LINSTOR >= 1.33).
func hasBackupSourceProps(snap *lapi.Snapshot) bool {
	for k := range snap.SnapshotDefinitionProps {
		if strings.HasPrefix(k, lapiconsts.NamespcBackupShipping+"/Source/") {
			return true
		}
	}

	return false
}

// GetSnapshotRemoteAndReadiness returns the snapshots primary remote and readiness.
// For "local-only" snapshots, this returns remote "", and ready if the snapshot is successful.
// For "remote" snapshots, this first looks for BackupShipping properties (LINSTOR >= 1.33)
// or backup flags (LINSTOR < 1.33). A "remote" snapshot is ready is the upload or download is successful.
func GetSnapshotRemoteAndReadiness(snap *lapi.Snapshot) (string, bool, error) {
	// For LINSTOR >= 1.33, first check if this is a snapshot being "received", in which case we have
	// BackupShipping/Target/BackupSrcRemote property set.
	if remote, ok := snap.SnapshotDefinitionProps[lapiconsts.NamespcBackupShipping+"/Target/BackupSrcRemote"]; ok {
		return remote, snap.SnapshotDefinitionProps[lapiconsts.NamespcBackupShipping+"/Target/ShippingStatus"] == "Success", nil
	}

	remote := ""
	ready := false

	// For LINSTOR >= 1.33, check if this snapshot is currently being uploaded by searching for
	// BackupShipping/Source/... properties.
	for k, v := range snap.SnapshotDefinitionProps {
		if strings.HasPrefix(k, lapiconsts.NamespcBackupShipping+"/Source/") && strings.HasSuffix(k, "BackupTargetRemote") {
			r := v

			if remote == "" {
				remote = r
				ready = snap.SnapshotDefinitionProps[fmt.Sprintf("%s/Source/%s/ShippingStatus", lapiconsts.NamespcBackupShipping, remote)] == "Success"
			} else {
				// Compare start times of backups, selecting the first one
				rTime, err := strconv.ParseInt(snap.SnapshotDefinitionProps[fmt.Sprintf("%s/Source/%s/BackupStartTimestamp", lapiconsts.NamespcBackupShipping, r)], 10, 64)
				if err != nil {
					return "", false, fmt.Errorf("malformed backup start timestamp for remote '%s': %w", r, err)
				}

				cTime, err := strconv.ParseInt(snap.SnapshotDefinitionProps[fmt.Sprintf("%s/Source/%s/BackupStartTimestamp", lapiconsts.NamespcBackupShipping, remote)], 10, 64)
				if err != nil {
					return "", false, fmt.Errorf("malformed backup start timestamp for remote '%s': %w", remote, err)
				}

				if rTime < cTime {
					remote = r
					ready = snap.SnapshotDefinitionProps[fmt.Sprintf("%s/Source/%s/ShippingStatus", lapiconsts.NamespcBackupShipping, remote)] == "Success"
				}
			}
		}
	}

	if remote != "" {
		return remote, ready, nil
	}

	// For LINSTOR <1.33, check the backup flag
	if slices.Contains(snap.Flags, lapiconsts.FlagBackup) {
		// Check deprecated Properties, as older LINSTOR versions may not have SnapshotDefinitionProps yet.
		return snap.Props["BackupShipping/BackupTargetRemote"], slices.Contains(snap.Flags, lapiconsts.FlagShipped), nil
	}

	// Local only snapshot
	return "", slices.Contains(snap.Flags, lapiconsts.FlagSuccessful), nil
}

// HealthIssueFromResource derives the health issues of a volume from its LINSTOR resources.
//
// A resource is abnormal if its state is unknown (satellite offline) or DRBD reports it as not
// promotable. A nil result means the volume is healthy, abnormal resources degrade the
// volume, and if no healthy resource is left the volume is inaccessible.
func HealthIssueFromResource(ress []lapi.ResourceWithVolumes) *volume.HealthIssue {
	if len(ress) == 0 {
		return &volume.HealthIssue{
			Status:  volume.HealthStatusInaccessible,
			Reason:  "NoReplicas",
			Message: "The volume has no deployed replica",
		}
	}

	abnormalRes := slices.DeleteFunc(slices.Clone(ress), func(res lapi.ResourceWithVolumes) bool {
		drbd := util.GetDrbdLayer(res.LayerObject)
		return res.State != nil && (drbd == nil || drbd.PromotionScore != 0)
	})

	var abnormalNodes []string
	for i := range abnormalRes {
		abnormalNodes = append(abnormalNodes, abnormalRes[i].NodeName)
	}

	switch len(abnormalNodes) {
	case 0:
		// All good
		return nil
	case len(ress):
		// All have issues
		return &volume.HealthIssue{
			Status:  volume.HealthStatusInaccessible,
			Reason:  "NoHealthyReplicas",
			Message: fmt.Sprintf("All deployed replicas have issues: %s", strings.Join(abnormalNodes, ", ")),
		}
	default:
		// Some have issues
		return &volume.HealthIssue{
			Status:  volume.HealthStatusDegraded,
			Reason:  "UnhealthyReplicas",
			Message: fmt.Sprintf("Degraded replicas on: %s", strings.Join(abnormalNodes, ", ")),
		}
	}
}

// Mount makes volumes consumable from the source to the target.
// Filesystems are formatted and block devices are bind mounted.
// Operates locally on the machines where it is called.
func (s *Linstor) Mount(ctx context.Context, source, target, fsType string, readonly bool, mntOpts []string) error {
	// If there is no fsType, then this is a block mode volume.
	var block bool
	if fsType == "" {
		block = true
	}

	s.log.WithFields(logrus.Fields{
		"source":          source,
		"target":          target,
		"mountOpts":       mntOpts,
		"filesystem":      fsType,
		"blockAccessMode": block,
	}).Info("mounting volume")

	var mntFlags []string

	if fsType != "nfs" {
		info, err := os.Stat(source)
		if err != nil {
			return fmt.Errorf("failed to stat source device: %w", err)
		}

		if (info.Mode() & os.ModeDevice) != os.ModeDevice {
			return fmt.Errorf("path %s is not a device", source)
		}

		if readonly {
			// xfs will try to write even on passing the "ro" option without the "norecovery" option
			mntOpts = append(mntOpts, "ro", "norecovery")

			// This requires DRBD 9.0.26+, older versions ignore this flag
			err := s.setDevReadOnly(ctx, source)
			if err != nil {
				return fmt.Errorf("failed to set source device readonly: %w", err)
			}
		} else {
			// Explicitly set -w option: otherwise mount may fall back to RO mount on promotion errors
			mntFlags = append(mntFlags, "-w")

			// We might be re-using an existing device that was set RO previously
			err := s.setDevReadWrite(ctx, source)
			if err != nil {
				return fmt.Errorf("failed to set source device readwrite: %w", err)
			}
		}
	}

	// This is a regular filesystem so format the device and create the mountpoint.
	if !block {
		if err := os.MkdirAll(target, os.FileMode(0o755)); err != nil {
			return fmt.Errorf("could not create target directory %s, %v", target, err)
		}
		// This is a block volume so create a file to bindmount to.
	} else {
		f, err := os.OpenFile(target, os.O_CREATE, os.FileMode(0o644))
		if err != nil {
			if !os.IsExist(err) {
				return fmt.Errorf("could not create bind target for block volume %s, %w", target, err)
			}
		} else {
			_ = f.Close()
		}
	}

	isMounted, err := s.mounter.IsMountPoint(target)
	if err != nil {
		return fmt.Errorf("unable to determine mount status of %s %v", target, err)
	}

	if block {
		// Sanity check for block volumes: we want to prevent "mount" from succeeding if the device is not usable.
		// For block volumes, we only do a bind mount, which in particular will not try to read or write to the device,
		// So we have to implement this sanity check here.
		var file *os.File
		if readonly {
			file, err = os.OpenFile(source, os.O_RDONLY, 0)
		} else {
			file, err = os.OpenFile(source, os.O_RDWR, 0)
		}

		if err != nil {
			return fmt.Errorf("could not open block device %s: %w", source, err)
		}

		err := file.Close()
		if err != nil {
			return fmt.Errorf("could not close block device %s: %w", source, err)
		}
	}

	if !isMounted {
		if fsType == "nfs" {
			u, err := url.Parse(source)
			if err != nil {
				return fmt.Errorf("could not parse NFS url: %w", err)
			}

			source = fmt.Sprintf("%s:%s", u.Hostname(), u.Path)
			mntOpts = append(mntOpts, fmt.Sprintf("port=%s,vers=4", u.Port()))
		} else if !block && !readonly {
			if err := utils.Fsck(ctx, source); err != nil {
				return fmt.Errorf("failed to run fsck on device '%s': %w", source, err)
			}
		}

		err = s.mounter.MountSensitiveWithoutSystemdWithMountFlags(source, target, fsType, mntOpts, nil, mntFlags)
		if err != nil {
			return err
		}
	}

	if block {
		return nil
	}

	if fsType != "nfs" {
		needResize, err := s.resizer.NeedResize(source, target)
		if err != nil {
			return fmt.Errorf("unable to determine if resize required: %w", err)
		}

		if needResize {
			_, err := s.resizer.Resize(source, target)
			if err != nil {
				unmountErr := s.Unmount(target)
				if unmountErr != nil {
					return fmt.Errorf("unable to unmount volume after failed resize (%w): %w", unmountErr, err)
				}

				return fmt.Errorf("unable to resize volume: %w", err)
			}
		}
	}

	return nil
}

func (s *Linstor) setDevReadOnly(ctx context.Context, srcPath string) error {
	_, err := exec.CommandContext(ctx, "blockdev", "--setro", srcPath).CombinedOutput()
	return err
}

func (s *Linstor) setDevReadWrite(ctx context.Context, srcPath string) error {
	_, err := exec.CommandContext(ctx, "blockdev", "--setrw", srcPath).CombinedOutput()
	return err
}

// IsMountPoint determines if a directory is a mountpoint.
//
// Non-existent paths return (false, nil).
func (s *Linstor) IsMountPoint(target string) (bool, error) {
	mounted, err := s.mounter.IsMountPoint(target)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}

		return false, err
	}

	return mounted, nil
}

// Unmount unmounts the target. Operates locally on the machines where it is called.
func (s *Linstor) Unmount(target string) error {
	s.log.WithFields(logrus.Fields{
		"target": target,
	}).Info("unmounting volume")

	err := mount.CleanupMountPoint(target, s.mounter, true)
	if err != nil {
		return fmt.Errorf("unable to cleanup mount point: %w", err)
	}

	return nil
}

// validResourceName returns an error if the input string is not a valid LINSTOR name
func validResourceName(resName string) error {
	if resName == "all" {
		return errors.New("not allowed to use 'all' as resource name")
	}

	b, err := regexp.MatchString("[[:alpha:]]", resName)
	if err != nil {
		return err
	} else if !b {
		return errors.New("resource name did not contain at least one alphabetic (A-Za-z) character")
	}

	re := "^[A-Za-z_][A-Za-z0-9\\-_]{1,47}$"
	b, err = regexp.MatchString(re, resName)
	if err != nil {
		return err
	} else if !b {
		// without open coding it (ugh!) as good as it gets
		return fmt.Errorf("resource name did not match: '%s'", re)
	}

	return nil
}

func nil404(e error) error {
	if errors.Is(e, lapi.NotFoundError) {
		return nil
	}
	return e
}

// GetVolumeStats determines filesystem usage, or the size of the device for raw block volumes.
func (s *Linstor) GetVolumeStats(path string) (volume.VolumeStats, error) {
	var stat unix.Stat_t

	err := unix.Stat(path, &stat)
	if err != nil {
		return volume.VolumeStats{}, err
	}

	// A block volume is the device node itself, statfs would report the file system holding the node (devtmpfs).
	if stat.Mode&unix.S_IFMT == unix.S_IFBLK {
		size, err := blockDeviceSize(&stat)
		if err != nil {
			return volume.VolumeStats{}, err
		}

		return volume.VolumeStats{TotalBytes: size, Block: true}, nil
	}

	var statfs unix.Statfs_t

	err = unix.Statfs(path, &statfs)
	if err != nil {
		return volume.VolumeStats{}, err
	}

	return volume.VolumeStats{
		AvailableBytes:  int64(statfs.Bavail) * int64(statfs.Bsize),
		TotalBytes:      int64(statfs.Blocks) * int64(statfs.Bsize),
		UsedBytes:       (int64(statfs.Blocks) - int64(statfs.Bfree)) * int64(statfs.Bsize),
		AvailableInodes: int64(statfs.Ffree),
		TotalInodes:     int64(statfs.Files),
		UsedInodes:      int64(statfs.Files) - int64(statfs.Ffree),
	}, nil
}

// blockDeviceSize returns the size of the block device in bytes. It is read from sysfs, so the device is never
// opened: DRBD restricts opens, and closing it again could trigger an auto-demote.
func blockDeviceSize(stat *unix.Stat_t) (int64, error) {
	rdev := uint64(stat.Rdev)
	p := fmt.Sprintf("/sys/dev/block/%d:%d/size", unix.Major(rdev), unix.Minor(rdev))

	raw, err := os.ReadFile(p)
	if err != nil {
		return 0, fmt.Errorf("failed to read block device size: %w", err)
	}

	sectors, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse block device size %q: %w", raw, err)
	}

	// sysfs always counts in 512-byte sectors, independent of the logical block size.
	return sectors * 512, nil
}

func (s *Linstor) NodeExpand(target string) error {
	mounts, err := s.mounter.List()
	if err != nil {
		return fmt.Errorf("failed to list mount points: %w", err)
	}

	i := slices.IndexFunc(mounts, func(m mount.MountPoint) bool {
		return m.Path == target
	})
	if i == -1 {
		// Mark this explicitly as a "NotExist" error so upper layers can pass it to CSI appropriately
		return fmt.Errorf("mount point '%s' not found: %w", target, os.ErrNotExist)
	}

	_, err = s.resizer.Resize(mounts[i].Device, target)
	return err
}

func (s *Linstor) ControllerExpand(ctx context.Context, vol *volume.Info) error {
	s.log.WithFields(logrus.Fields{
		"volume": fmt.Sprintf("%+v", vol),
	}).Info("controller expand volume")

	volumeDefinitionModify := lapi.VolumeDefinitionModify{
		SizeKib: uint64(vol.Size() / KiB),
	}

	volumeDefinition, err := s.client.ResourceDefinitions.GetVolumeDefinition(ctx, vol.ResourceName, vol.VolumeNumber)
	if err != nil {
		return fmt.Errorf("failed to get volume definition '%s' for resize: %w", &vol.ID, err)
	}

	// A volume that is already at least as large as requested needs no resize. Report its actual size, so the CO
	// sees the real capacity, for example after a user lowered the PVC request to recover from a failed expansion.
	if volumeDefinitionModify.SizeKib <= volumeDefinition.SizeKib {
		vol.DeviceBytes[vol.VolumeNumber] = int64(volumeDefinition.SizeKib) * KiB

		return nil
	}

	err = s.client.ResourceDefinitions.ModifyVolumeDefinition(ctx, vol.ResourceName, vol.VolumeNumber, volumeDefinitionModify)
	if err != nil {
		return err
	}

	return nil
}

func (s *Linstor) GetNodeTopologies(ctx context.Context, nodename string) (*csi.Topology, error) {
	topo := &csi.Topology{
		Segments: map[string]string{
			topology.LinstorNodeKey: nodename,
		},
	}

	var pools []lapi.StoragePool

	if s.labelBySP {
		cached := true

		p, err := s.client.Nodes.GetStoragePools(ctx, nodename, &lapi.ListOpts{Cached: &cached})
		if err != nil {
			return nil, fmt.Errorf("failed to get storage pools for node: %w", err)
		}

		pools = p
	}

	// Ideally we could pass the configured storage pools as a single "linbit.com/storage-pool = [pool1, pool2, ...]".
	// Unfortunately, setting a list for topologies is not supported. Instead we create a unique key for each storage
	// pool.
	// See https://github.com/container-storage-interface/spec/issues/255
	for i := range pools {
		label := topology.ToStoragePoolLabel(pools[i].StoragePoolName)
		topo.Segments[label] = "true"
	}

	node, err := s.client.Nodes.Get(ctx, nodename)
	if err != nil {
		return nil, fmt.Errorf("failed to get node: %w", err)
	}

	auxPrefix := s.client.PropertyNamespace + "/"
	for k, v := range node.Props {
		if strings.HasPrefix(k, auxPrefix) {
			topo.Segments[k[len(auxPrefix):]] = v
		}
	}

	return topo, nil
}

// deleteResourceGroupIfUnused removes a resource group unless other resource definitions still use it.
func (s *Linstor) deleteResourceGroupIfUnused(ctx context.Context, rgName string) error {
	if rgName == "DfltRscGrp" {
		// Don't try to delete the default resource group
		return nil
	}

	err := s.client.ResourceGroups.Delete(ctx, rgName)
	if errors.Is(err, lapi.ApiCallRcErr(lapiconsts.FailExistsRscDfn)) {
		return nil
	}

	return nil404(err)
}

// SortByPreferred sorts nodes based on the given topology preferences.
//
// The resulting list of nodes contains the same nodes as in the input, but sorted by the preferred topologies.
// A node matching the first preferred topology will be first in the output, after that nodes that match the first
// preferred topology via volume.RemoteAccessPolicy, after that nodes for the second preferred topology, until
// at the end all nodes that don't match any preferred topology are listed.
func (s *Linstor) SortByPreferred(ctx context.Context, nodes []string, remotePolicy volume.RemoteAccessPolicy, preferred []*csi.Topology) ([]string, error) {
	prefMap := make(map[string]int)

	for _, node := range nodes {
		prefMap[node] = math.MaxInt
	}

	order := 0

	if len(preferred) == 0 {
		// If there is no preferred topology, select a random order, so we don't always end up with the
		// same selected node for downloading backups.
		rand.Shuffle(len(nodes), func(i, j int) {
			nodes[i], nodes[j] = nodes[j], nodes[i]
		})

		return nodes, nil
	}

	for _, pref := range preferred {
		// First add the original node directly
		nodes, err := s.client.NodesForTopology(ctx, pref.GetSegments())
		if err != nil {
			return nil, fmt.Errorf("failed to fetch nodes for topology: %w", err)
		}

		for _, node := range nodes {
			if prefMap[node] == math.MaxInt {
				prefMap[node] = order
			}
		}

		order++

		for _, sel := range remotePolicy.AccessibleSelectors(pref.GetSegments()) {
			nodes, err = s.client.NodesForTopology(ctx, sel.Segment, sel.Missing...)
			if err != nil {
				return nil, fmt.Errorf("failed to fetch nodes for topology: %w", err)
			}

			for _, node := range nodes {
				if prefMap[node] == math.MaxInt {
					prefMap[node] = order
				}
			}

			order++
		}
	}

	orderedNodes := make([]string, len(nodes))
	copy(orderedNodes, nodes)

	sort.SliceStable(orderedNodes, func(i, j int) bool {
		return prefMap[orderedNodes[i]] < prefMap[orderedNodes[j]]
	})

	return orderedNodes, nil
}
