package volume

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/piraeusdatastore/linstor-csi/pkg/linstor"
)

//go:generate go tool enumer -type=SnapshotType -trimprefix=SnapshotType

type SnapshotType int

const (
	SnapshotTypeInCluster SnapshotType = iota
	SnapshotTypeS3
	SnapshotTypeLinstor
	SnapshotTypeUnknown
)

type SnapshotParameters struct {
	Type                     SnapshotType  `json:"type,omitempty"`
	AllowIncremental         bool          `json:"allow-incremental"`
	MaxIncrements            int           `json:"max-increments,omitempty"`
	FullSnapshotAfter        time.Duration `json:"full-snapshot-after,omitempty"`
	RemoteName               string        `json:"remote-name,omitempty"`
	DeleteLocal              bool          `json:"delete-local,omitempty"`
	ChangedBlockTracking     bool          `json:"changed-block-tracking,omitempty"`
	S3Endpoint               string        `json:"s3-endpoint,omitempty"`
	S3Bucket                 string        `json:"s3-bucket,omitempty"`
	S3SigningRegion          string        `json:"s3-signing-region,omitempty"`
	S3UsePathStyle           bool          `json:"s3-use-path-style"`
	S3AccessKey              string        `json:"-"`
	S3SecretKey              string        `json:"-"`
	LinstorTargetUrl         string        `json:"linstor-target-url,omitempty"`
	LinstorTargetClusterID   string        `json:"linstor-target-cluster-id,omitempty"`
	LinstorTargetStoragePool string        `json:"linstor-target-storage-pool,omitempty"`
}

func NewSnapshotParameters(params, secrets map[string]string) (*SnapshotParameters, error) {
	p := &SnapshotParameters{}

	for k, v := range params {
		if !strings.HasPrefix(k, linstor.SnapshotParameterNamespace) {
			log.WithField("key", k).Debug("skipping parameter without snapshot parameter prefix")
			continue
		}

		k = k[len(linstor.SnapshotParameterNamespace):]

		switch k {
		case "/type":
			t, err := SnapshotTypeString(v)
			if err != nil {
				return nil, err
			}

			p.Type = t
		case "/delete-local":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, err
			}

			p.DeleteLocal = b
		case "/changed-block-tracking":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, err
			}

			p.ChangedBlockTracking = b
		case "/allow-incremental":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, err
			}

			p.AllowIncremental = b
		case "/max-increments":
			n, err := strconv.Atoi(v)
			if err != nil {
				return nil, fmt.Errorf("invalid %s%s: %w", linstor.SnapshotParameterNamespace, k, err)
			}

			if n < 0 {
				return nil, fmt.Errorf("%s%s must not be negative", linstor.SnapshotParameterNamespace, k)
			}

			p.MaxIncrements = n
		case "/full-snapshot-after":
			d, err := time.ParseDuration(v)
			if err != nil {
				return nil, fmt.Errorf("invalid %s%s: %w", linstor.SnapshotParameterNamespace, k, err)
			}

			if d < 0 {
				return nil, fmt.Errorf("%s%s must not be negative", linstor.SnapshotParameterNamespace, k)
			}

			p.FullSnapshotAfter = d
		case "/remote-name":
			p.RemoteName = v
		case "/s3-endpoint":
			p.S3Endpoint = v
		case "/s3-bucket":
			p.S3Bucket = v
		case "/s3-signing-region":
			p.S3SigningRegion = v
		case "/s3-use-path-style":
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, err
			}

			p.S3UsePathStyle = b
		case "/linstor-target-url":
			p.LinstorTargetUrl = v
		case "/linstor-target-cluster-id":
			p.LinstorTargetClusterID = v
		case "/linstor-target-storage-pool":
			p.LinstorTargetStoragePool = v
		default:
			log.WithField("key", k).Warn("ignoring unknown snapshot parameter key")
		}
	}

	if p.Type != SnapshotTypeInCluster && p.RemoteName == "" {
		return nil, fmt.Errorf("snapshots of type `%s` require specifying a %s/remote-name", p.Type, linstor.SnapshotParameterNamespace)
	}

	if p.Type == SnapshotTypeInCluster && p.DeleteLocal {
		return nil, fmt.Errorf("cannot use %s/delete-local with in-cluster snapshots", linstor.SnapshotParameterNamespace)
	}

	// LINSTOR creates backups itself, without the flag.
	if p.Type != SnapshotTypeInCluster && p.ChangedBlockTracking {
		return nil, fmt.Errorf("cannot use %s/changed-block-tracking with snapshots of type `%s`", linstor.SnapshotParameterNamespace, p.Type)
	}

	p.S3AccessKey = secrets["access-key"]
	p.S3SecretKey = secrets["secret-key"]

	return p, nil
}

func (s *SnapshotParameters) String() string {
	// NB: we use a value here instead of a pointer, so we don't recurse endlessly.
	return fmt.Sprint(SnapshotParameters{
		Type:                     s.Type,
		AllowIncremental:         s.AllowIncremental,
		MaxIncrements:            s.MaxIncrements,
		FullSnapshotAfter:        s.FullSnapshotAfter,
		RemoteName:               s.RemoteName,
		ChangedBlockTracking:     s.ChangedBlockTracking,
		S3Endpoint:               s.S3Endpoint,
		S3Bucket:                 s.S3Bucket,
		S3SigningRegion:          s.S3SigningRegion,
		S3UsePathStyle:           s.S3UsePathStyle,
		S3AccessKey:              "***",
		S3SecretKey:              "***",
		LinstorTargetUrl:         s.LinstorTargetUrl,
		LinstorTargetClusterID:   s.LinstorTargetClusterID,
		LinstorTargetStoragePool: s.LinstorTargetStoragePool,
	})
}
