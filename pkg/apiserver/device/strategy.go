package device

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/names"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/structured-merge-diff/v4/fieldpath"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	edgeschema "xiaoshiai.cn/edge/pkg/apiserver/schema"
)

type deviceStrategy struct {
	runtime.ObjectTyper
	names.NameGenerator
}

var Strategy = deviceStrategy{edgeschema.Scheme, names.SimpleNameGenerator}

func (deviceStrategy) NamespaceScoped() bool {
	return false
}

func (deviceStrategy) PrepareForCreate(ctx context.Context, obj runtime.Object) {
}

func (deviceStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
}

func (deviceStrategy) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	return nil
}

// WarningsOnCreate returns warnings for the creation of the given object.
func (deviceStrategy) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string { return nil }

// Canonicalize normalizes the object after validation.
func (deviceStrategy) Canonicalize(obj runtime.Object) {
}

func (deviceStrategy) AllowCreateOnUpdate() bool {
	return true
}

func (deviceStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return nil
}

// WarningsOnUpdate returns warnings for the given update.
func (deviceStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

func (deviceStrategy) AllowUnconditionalUpdate() bool {
	return true
}

type deviceStatusStrategy struct {
	deviceStrategy
}

// StatusStrategy wraps and exports the used podStrategy for the storage package.
var StatusStrategy = deviceStatusStrategy{Strategy}

// GetResetFields returns the set of fields that get reset by the strategy
// and should not be modified by the user.
func (deviceStatusStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	return map[fieldpath.APIVersion]*fieldpath.Set{
		"v1": fieldpath.NewSet(
			fieldpath.MakePathOrDie("spec"),
			fieldpath.MakePathOrDie("metadata", "deletionTimestamp"),
			fieldpath.MakePathOrDie("metadata", "ownerReferences"),
		),
	}
}

func (deviceStatusStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newDevice := obj.(*edgev1.Device)
	oldDevice := old.(*edgev1.Device)
	newDevice.Spec = oldDevice.Spec
	newDevice.DeletionTimestamp = nil
	newDevice.OwnerReferences = oldDevice.OwnerReferences
}

func (deviceStatusStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return nil
}

// WarningsOnUpdate returns warnings for the given update.
func (deviceStatusStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

// GetAttrs returns labels and fields of a given object for filtering purposes.
func GetAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	device, ok := obj.(*edgev1.Device)
	if !ok {
		return nil, nil, fmt.Errorf("not an event")
	}
	return labels.Set(device.Labels), ToSelectableFields(device), nil
}

// Matcher returns a selection predicate for a given label and field selector.
func Matcher(label labels.Selector, field fields.Selector) storage.SelectionPredicate {
	return storage.SelectionPredicate{
		Label:    label,
		Field:    field,
		GetAttrs: GetAttrs,
	}
}

// ToSelectableFields returns a field set that represents the object.
func ToSelectableFields(device *edgev1.Device) fields.Set {
	objectMetaFieldsSet := generic.ObjectMetaFieldsSet(&device.ObjectMeta, true)
	specificFieldsSet := fields.Set{}
	return generic.MergeFieldsSets(specificFieldsSet, objectMetaFieldsSet)
}

func Indexers() *cache.Indexers {
	return &cache.Indexers{}
}
