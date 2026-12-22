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

package linstor

import (
	lc "github.com/LINBIT/golinstor"
)

const (
	// DriverName is the name used in CSI calls for this driver.
	DriverName = "linstor.csi.linbit.com"

	// LinstorBackupKVName is the name of the KV store used to map L2L backups to local snapshot names
	LinstorBackupKVName = "csi-backup-mapping"

	// LegacyParameterPassKey is the Aux props key in linstor where serialized CSI parameters
	// are stored.
	LegacyParameterPassKey = lc.NamespcAuxiliary + "/csi-volume-annotations"

	// PropertyProvisioningCompletedBy is the Aux props key in LINSTOR intentifying this resource as
	// fully provisioned by this plugin.
	PropertyProvisioningCompletedBy = lc.NamespcAuxiliary + "/csi-provisioning-completed-by"

	// PropertyProvisioningCompletedFor is the Aux props key in LINSTOR holding the ID of the volume that
	// PropertyProvisioningCompletedBy was set for. LINSTOR copies the resource definition properties when
	// restoring a snapshot or cloning, so the marker alone can't tell a finished volume from a copy of one.
	PropertyProvisioningCompletedFor = lc.NamespcAuxiliary + "/csi-provisioning-completed-for"

	// PropertyCbtNamespace holds the changed block tracking records of a resource definition. A restored or
	// cloned volume must not inherit them.
	PropertyCbtNamespace = lc.NamespcAuxiliary + "/csi-cbt"

	// PropertyCbtLast holds "<snapshot>/<CBT id>" of the last snapshot with changed block tracking that this
	// plugin recorded for the resource.
	PropertyCbtLast = PropertyCbtNamespace + "/last"

	// PropertyCbtBasePrefix followed by a snapshot name holds "<snapshot>/<CBT id>" of the CBT snapshot taken
	// before it. GetMetadataDelta needs it to check its base snapshot, which may already be deleted. The key is
	// removed with the snapshot.
	PropertyCbtBasePrefix = PropertyCbtNamespace + "/base/"

	// PropertyCSIVolumeName tags a volume definition with its backing CSI volume (PV) name, marking a CG member.
	PropertyCSIVolumeName = lc.NamespcAuxiliary + "/csi-volume-name"

	// ConsistencyGroupLabel is the PVC label whose value groups a namespace's volumes into one LINSTOR resource.
	ConsistencyGroupLabel = DriverName + "/consistency-group"

	// ParameterNamespace is the preferred namespace when setting parameters in
	ParameterNamespace = DriverName

	// SnapshotParameterNamespace is the namespace when setting snapshot parameters in storage and snapshot classes.
	SnapshotParameterNamespace = "snap." + DriverName

	// PropertyNamespace is the namespace for LINSTOR properties in kubernetes storage class parameters.
	PropertyNamespace = "property." + DriverName

	// ResourceGroupNamespace is the UUID namespace for generated resource groups
	ResourceGroupNamespace = "resourcegroup." + DriverName
)
