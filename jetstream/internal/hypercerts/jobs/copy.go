package jobs

import (
	"fmt"
	"reflect"
	"sync"
	"time"
)

func cloneTimePointer(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func (j Job) clone() Job                       { return deepCopy(j) }
func (d data) clone() data                     { return deepCopy(d) }
func (d JobDiagnostics) clone() JobDiagnostics { return deepCopy(d) }
func (d RepositoryDetail) clone() RepositoryDetail {
	return deepCopy(d)
}

func cloneRepositoryDetails(details []RepositoryDetail) []RepositoryDetail {
	return deepCopy(details)
}

// deepCopy copies v with nothing shared, keeping nil distinct from empty. It
// walks every field, so a new field cannot be forgotten; it panics on a type it
// cannot copy safely (an unexported reference field, interface, chan or func).
func deepCopy[T any](v T) T {
	var out T
	copyInto(reflect.ValueOf(&out).Elem(), reflect.ValueOf(v))
	return out
}

func copyInto(dst, src reflect.Value) {
	dst.Set(src)
	if !hasReference(src.Type()) {
		return
	}
	switch src.Kind() {
	case reflect.Pointer:
		if !src.IsNil() {
			dst.Set(reflect.New(src.Type().Elem()))
			copyInto(dst.Elem(), src.Elem())
		}
	case reflect.Slice:
		if !src.IsNil() {
			dst.Set(reflect.MakeSlice(src.Type(), src.Len(), src.Len()))
			copyElements(dst, src)
		}
	case reflect.Array:
		copyElements(dst, src)
	case reflect.Map:
		copyMap(dst, src)
	case reflect.Struct:
		copyFields(dst, src)
	default:
		panic(fmt.Sprintf("jobs: deepCopy cannot copy %s (%s)", src.Type(), src.Kind()))
	}
}

func copyMap(dst, src reflect.Value) {
	if src.IsNil() {
		return
	}
	if hasReference(src.Type().Key()) {
		panic(fmt.Sprintf("jobs: deepCopy cannot copy map key type %s", src.Type().Key()))
	}
	dst.Set(reflect.MakeMapWithSize(src.Type(), src.Len()))
	elem := reflect.New(src.Type().Elem()).Elem()
	for iter := src.MapRange(); iter.Next(); {
		copyInto(elem, iter.Value())
		dst.SetMapIndex(iter.Key(), elem)
	}
}

func copyFields(dst, src reflect.Value) {
	for i := range src.NumField() {
		if !hasReference(src.Type().Field(i).Type) {
			continue
		}
		if !dst.Field(i).CanSet() {
			panic(fmt.Sprintf("jobs: deepCopy cannot copy unexported reference field %s.%s", src.Type(), src.Type().Field(i).Name))
		}
		copyInto(dst.Field(i), src.Field(i))
	}
}

func copyElements(dst, src reflect.Value) {
	if !hasReference(src.Type().Elem()) {
		reflect.Copy(dst, src)
		return
	}
	for i := range src.Len() {
		copyInto(dst.Index(i), src.Index(i))
	}
}

var (
	timeType        = reflect.TypeFor[time.Time]()
	referenceByType sync.Map // reflect.Type -> bool
)

// hasReference reports whether assigning a value of type t shares memory with
// the original. time.Time counts as a value: its *Location is immutable.
func hasReference(t reflect.Type) bool {
	if cached, ok := referenceByType.Load(t); ok {
		return cached.(bool)
	}
	result := false
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Interface, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		result = true
	case reflect.Array:
		result = hasReference(t.Elem())
	case reflect.Struct:
		if t != timeType {
			for i := range t.NumField() {
				if hasReference(t.Field(i).Type) {
					result = true
					break
				}
			}
		}
	}
	referenceByType.Store(t, result)
	return result
}
