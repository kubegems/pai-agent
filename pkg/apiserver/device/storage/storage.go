package storage

import (
	"net/http"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"
	"k8s.io/apiserver/pkg/registry/generic"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/kubernetes/pkg/printers"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	registrydevice "xiaoshiai.cn/edge/pkg/apiserver/device"
)

// REST implements a RESTStorage for pods
type REST struct {
	*genericregistry.Store
}

// NewStorage returns a RESTStorage object that will work against pods.
func NewStorage(optsGetter generic.RESTOptionsGetter, proxyTransport http.RoundTripper) (*REST, *StatusREST, error) {
	store := &genericregistry.Store{
		NewFunc:                   func() runtime.Object { return &edgev1.Device{} },
		NewListFunc:               func() runtime.Object { return &edgev1.DeviceList{} },
		PredicateFunc:             registrydevice.Matcher,
		DefaultQualifiedResource:  edgev1.Resource("devices"),
		SingularQualifiedResource: edgev1.Resource("device"),

		CreateStrategy:      registrydevice.Strategy,
		UpdateStrategy:      registrydevice.Strategy,
		DeleteStrategy:      registrydevice.Strategy,
		ReturnDeletedObject: true,

		// TableConvertor: printerstorage.NewDefaultTableConvertor{TableGenerator: printers.NewTableGenerator().With(AddHandlers)},
		TableConvertor: rest.NewDefaultTableConvertor(edgev1.Resource("devices")),
	}
	options := &generic.StoreOptions{
		RESTOptions: optsGetter,
		AttrFunc:    registrydevice.GetAttrs,
		Indexers:    registrydevice.Indexers(),
	}
	if err := store.CompleteWithOptions(options); err != nil {
		return nil, nil, err
	}

	statusStore := *store
	statusStore.UpdateStrategy = registrydevice.StatusStrategy
	statusStore.ResetFieldsStrategy = registrydevice.StatusStrategy

	rest := &REST{Store: store}
	statusREST := &StatusREST{Store: &statusStore}
	return rest, statusREST, nil
}

func AddHandlers(h printers.PrintHandler) {
	devicesColumnDefinitions := []metav1.TableColumnDefinition{
		{Name: "Name", Type: "string", Format: "name", Description: metav1.ObjectMeta{}.SwaggerDoc()["name"]},
		{Name: "Age", Type: "string", Description: metav1.ObjectMeta{}.SwaggerDoc()["creationTimestamp"]},
		{Name: "Status", Type: "string", Description: ""},
	}
	h.TableHandler(devicesColumnDefinitions, printDevices)
}

func printDevices(obj *edgev1.Device, options *metav1.TableOptions) metav1.TableRow {
	row := metav1.TableRow{
		Object: runtime.RawExtension{Object: obj},
	}
	row.Cells = append(row.Cells,
		obj.Name,
		duration.HumanDuration(time.Since(obj.CreationTimestamp.Time)),
		obj.Status.Tunnel.Status,
	)
	return row
}

// Implement ShortNamesProvider
var _ rest.ShortNamesProvider = &REST{}

// ShortNames implements the ShortNamesProvider interface. Returns a list of short names for a resource.
func (r *REST) ShortNames() []string {
	return []string{"dev"}
}

// Implement CategoriesProvider
var _ rest.CategoriesProvider = &REST{}

// Categories implements the CategoriesProvider interface. Returns a list of categories a resource is part of.
func (r *REST) Categories() []string {
	return []string{"edge"}
}

// StatusREST implements the REST endpoint for changing the status of a pod.
type StatusREST struct {
	*genericregistry.Store
}
