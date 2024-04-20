package v1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/version"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,singular=device,shortName=dev
// +kubebuilder:subresource:status
type Device struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              DeviceSpec   `json:"spec,omitempty"`
	Status            DeviceStatus `json:"status,omitempty"`
}
type DeviceSpec struct {
	Authentication Authentication `json:"authentication,omitempty"`
}

type Authentication struct {
	Token string `json:"token,omitempty"`
}

type DeviceStatus struct {
	Capability CapabilityStatus `json:"capability,omitempty"`
	Tunnel     TunnelStatus     `json:"tunnel,omitempty"`
}

type CapabilityStatus struct {
	Capability []string          `json:"capability,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	ReportedAt *metav1.Time      `json:"reportedAt,omitempty"`
}

type ConnectStatus string

const (
	ConnectStatusConnected    ConnectStatus = "connected"
	ConnectStatusDisconnected ConnectStatus = "disconnected"
	ConnectStatusUnknown      ConnectStatus = "unknown"
)

type TunnelStatus struct {
	Status           ConnectStatus `json:"status,omitempty"`
	Via              []string      `json:"via,omitempty"`
	OnlineTimestamp  *metav1.Time  `json:"onlineTimestamp,omitempty"`
	OfflineTimestamp *metav1.Time  `json:"offlineTimestamp,omitempty"`
}

// +kubebuilder:object:root=true
type DeviceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Device `json:"items"`
}

// +kubebuilder:object:root=true
type Cluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ClusterSpec   `json:"spec,omitempty"`
	Status            ClusterStatus `json:"status,omitempty"`
}

type ClusterSpec struct {
	// Devices is a list of devices that are part of the cluster and registered to edge.
	// +listType=map
	// +listMapKey=name
	Devices []corev1.TypedLocalObjectReference `json:"devices,omitempty"`
}

type ClusterStatus struct {
	Version version.Info `json:"version,omitempty"`
}

// +kubebuilder:object:root=true
type ClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Cluster `json:"items"`
}

// +kubebuilder:object:root=true
type DeviceProxyOptions struct {
	metav1.TypeMeta

	// Path is the URL path to use for the current proxy request
	Path string
}
