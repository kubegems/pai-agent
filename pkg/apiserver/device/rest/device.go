package rest

import (
	"net/http"

	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/registry/rest"
	genericapiserver "k8s.io/apiserver/pkg/server"
	serverstorage "k8s.io/apiserver/pkg/server/storage"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	devicestore "xiaoshiai.cn/edge/pkg/apiserver/device/storage"
	edgescheme "xiaoshiai.cn/edge/pkg/apiserver/schema"
)

type RESTStorageProvider struct {
	Transport http.RoundTripper
}

func (p RESTStorageProvider) NewRESTStorage(apiResourceConfigSource serverstorage.APIResourceConfigSource, restOptionsGetter generic.RESTOptionsGetter) (genericapiserver.APIGroupInfo, error) {
	device, deviceStatus, err := devicestore.NewStorage(restOptionsGetter, p.Transport)
	if err != nil {
		return genericapiserver.APIGroupInfo{}, err
	}
	apiGroupInfo := genericapiserver.NewDefaultAPIGroupInfo(edgev1.GroupName, edgescheme.Scheme, edgescheme.ParameterCodec, edgescheme.Codecs)
	storage := apiGroupInfo.VersionedResourcesStorageMap["v1"]
	if storage == nil {
		storage = map[string]rest.Storage{}
	}
	if resource := "devices"; apiResourceConfigSource.ResourceEnabled(edgev1.SchemeGroupVersion.WithResource(resource)) {
		storage[resource] = device
		storage[resource+"/status"] = deviceStatus
		storage[resource+"/proxy"] = &ProxyREST{Store: device.Store, ProxyTransport: p.Transport}
		// storage[resource+"/exec"] = podStorage.Exec
		// storage[resource+"/portforward"] = podStorage.PortForward
	}
	if len(storage) > 0 {
		apiGroupInfo.VersionedResourcesStorageMap[edgev1.SchemeGroupVersion.Version] = storage
	}
	return apiGroupInfo, nil
}
