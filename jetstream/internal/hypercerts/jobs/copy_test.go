package jobs

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/stretchr/testify/require"
)

// Fills every field of each copied type, clones, then mutates the clone deeply:
// the source must be unchanged.
func TestCopiesAreDeepAndComplete(t *testing.T) {
	require.Empty(t, deepCloneProblem(Job.clone), "Job.clone")
	require.Empty(t, deepCloneProblem(data.clone), "data.clone")
	require.Empty(t, deepCloneProblem(JobDiagnostics.clone), "JobDiagnostics.clone")
	require.Empty(t, deepCloneProblem(RepositoryDetail.clone), "RepositoryDetail.clone")
	require.Empty(t, deepCloneProblem(cloneRepositoryDetails), "cloneRepositoryDetails")
}

// The check itself must fail on the two ways a copy goes wrong.
func TestDeepCloneCheckDetectsBrokenCopies(t *testing.T) {
	shallow := func(j Job) Job { return j }
	require.Contains(t, deepCloneProblem(shallow), "shared", "a copy that keeps a pointer, slice or map")

	forgetsCounter := func(j Job) Job {
		j = j.clone()
		j.CompletedRepos = 0
		return j
	}
	require.Contains(t, deepCloneProblem(forgetsCounter), "differs", "a copy that drops a json:\"-\" field")

	forgetsPointer := func(d data) data {
		d = d.clone()
		for id, job := range d.Jobs {
			job.RecoveryScopeSealed = nil
			d.Jobs[id] = job
		}
		return d
	}
	require.Contains(t, deepCloneProblem(forgetsPointer), "differs", "a copy that drops a nested pointer")
}

func TestDeepCopyRefusesWhatItCannotCopy(t *testing.T) {
	type hidden struct{ ids []string }
	require.PanicsWithValue(t, "jobs: deepCopy cannot copy unexported reference field jobs.hidden.ids", func() { deepCopy(hidden{ids: []string{"a"}}) })
	require.Panics(t, func() { deepCopy(struct{ Any any }{}) })
	require.Panics(t, func() { deepCopy(struct{ F func() }{}) })
}

func TestDeepCopyKeepsNilDistinctFromEmpty(t *testing.T) {
	copied := deepCopy(Job{RecoveryDIDs: []string{}})
	require.NotNil(t, copied.RecoveryDIDs)
	require.Empty(t, copied.RecoveryDIDs)
	require.Nil(t, deepCopy(Job{}).RecoveryDIDs)
}

// deepCloneProblem fills a T with a distinct non-zero value in every field,
// clones it, and returns what is wrong with the copy, or "" when it is sound:
// it must equal its source, and changing every reference-typed field of the copy
// must leave the source untouched.
func deepCloneProblem[T any](clone func(T) T) string {
	var original, pristine T
	(&valueFiller{}).fill(reflect.ValueOf(&original).Elem())
	(&valueFiller{}).fill(reflect.ValueOf(&pristine).Elem())
	copied := clone(original)
	if !reflect.DeepEqual(pristine, copied) {
		return fmt.Sprintf("the copy differs from its source: a field was dropped or altered\nsource: %+v\ncopy:   %+v", pristine, copied)
	}
	mutate(reflect.ValueOf(&copied).Elem())
	if !reflect.DeepEqual(pristine, original) {
		return fmt.Sprintf("changing the copy changed its source: a pointer, slice or map field is shared, so clone must copy it\nbefore: %+v\nafter:  %+v", pristine, original)
	}
	return ""
}

// structFields returns the exported fields of v, which can be set. An
// unexported field is skipped when it is a plain value, and refused when it
// holds a reference, because the test cannot reach it to prove it is copied.
func structFields(v reflect.Value) []reflect.Value {
	var fields []reflect.Value
	for i := range v.NumField() {
		field := v.Field(i)
		switch {
		case field.CanSet():
			fields = append(fields, field)
		case hasReference(field.Type()):
			panic(fmt.Sprintf("%s.%s is unexported and holds a reference: make it exported or deep-copy it and extend this test", v.Type(), v.Type().Field(i).Name))
		}
	}
	return fields
}

// valueFiller gives each value it sets a different number, so a copy that
// swaps two fields of one type is caught as well.
type valueFiller struct{ n int }

func (f *valueFiller) fill(v reflect.Value) {
	f.n++
	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(f.n))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(uint64(f.n))
	case reflect.Float32, reflect.Float64:
		v.SetFloat(float64(f.n))
	case reflect.String:
		v.SetString(fmt.Sprintf("value-%d", f.n))
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		f.fill(v.Elem())
	case reflect.Slice:
		slice := reflect.MakeSlice(v.Type(), 2, 2)
		for i := range 2 {
			f.fill(slice.Index(i))
		}
		v.Set(slice)
	case reflect.Array:
		for i := range v.Len() {
			f.fill(v.Index(i))
		}
	case reflect.Map:
		entries := reflect.MakeMap(v.Type())
		for range 2 {
			key, value := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
			f.fill(key)
			f.fill(value)
			entries.SetMapIndex(key, value)
		}
		v.Set(entries)
	case reflect.Struct:
		if v.Type() == timeType {
			v.Set(reflect.ValueOf(time.Date(2026, 1, 1, 0, 0, f.n, 0, time.UTC)))
			return
		}
		for _, field := range structFields(v) {
			f.fill(field)
		}
	default:
		panic(fmt.Sprintf("deepCloneProblem cannot fill a %s (%s): teach valueFiller about it", v.Type(), v.Kind()))
	}
}

// mutate changes everything reachable from v: each scalar, each pointee, each
// slice element, each map value, and the maps themselves.
func mutate(v reflect.Value) {
	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(!v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(v.Int() + 1000)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(v.Uint() + 1000)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(v.Float() + 1000)
	case reflect.String:
		v.SetString(v.String() + "-mutated")
	case reflect.Pointer:
		if !v.IsNil() {
			mutate(v.Elem())
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			mutate(v.Index(i))
		}
	case reflect.Map:
		for _, key := range v.MapKeys() {
			value := reflect.New(v.Type().Elem()).Elem()
			value.Set(v.MapIndex(key))
			mutate(value)
			v.SetMapIndex(key, value)
		}
		extra := reflect.New(v.Type().Key()).Elem()
		(&valueFiller{n: 1 << 20}).fill(extra)
		v.SetMapIndex(extra, reflect.New(v.Type().Elem()).Elem())
	case reflect.Struct:
		if v.Type() == timeType {
			v.Set(reflect.ValueOf(v.Interface().(time.Time).Add(time.Hour)))
			return
		}
		for _, field := range structFields(v) {
			mutate(field)
		}
	}
}

// Compares deepCopy with the JSON round trip it replaced, on documents with
// realistic job history.
func BenchmarkCloneDocument(b *testing.B) {
	for _, c := range []struct {
		name                                  string
		recoveryJobs, recoveryDIDs, rejection int
	}{
		{"50jobs", 0, 0, 0},
		{"50jobs_5recovery_x100", 5, 100, 0},
		{"50jobs_5recovery_x4096", 5, 4096, 0},
		{"50jobs_5recovery_x4096_1000rejections", 5, 4096, 1000},
	} {
		doc := benchmarkDocument(50, c.recoveryJobs, c.recoveryDIDs, c.rejection)
		b.Run(c.name+"/deepCopy", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = doc.clone()
			}
		})
		b.Run(c.name+"/json", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				encoded, err := json.Marshal(doc)
				require.NoError(b, err)
				var out data
				require.NoError(b, json.Unmarshal(encoded, &out))
			}
		})
	}
}

func benchmarkDocument(jobs, recoveryJobs, recoveryDIDs, rejections int) data {
	d := emptyData()
	now := time.Now().UTC()
	collections := []string{"org.hypercerts.claim.activity", "org.hypercerts.claim.evaluation", "app.certified.badge.award"}
	for i := range jobs {
		pds := fmt.Sprintf("https://pds%d.example.com", i)
		j := newJob(pds, selection.Policy{Revision: 3, Collections: collections}, "source_added", uint64(i))
		j.State, j.Cursor, j.TotalRepos, j.CompletedRepos = Complete, "cursor", 1_000_000, 1_000_000
		j.LastProgressAt = &now
		j.Evidence = &AcquisitionEvidence{Scanned: 5, LastProgressAt: now}
		j.LastFailure = &JobFailure{Stage: "x", Category: "y", FailedAt: now}
		if i < recoveryJobs {
			sealed := true
			j.Reason, j.RecoveryScopeSealed = ReasonRepositoryRecovery, &sealed
			for k := range recoveryDIDs {
				j.RecoveryDIDs = append(j.RecoveryDIDs, fmt.Sprintf("did:plc:%024d", k+i*100000))
			}
		}
		d.Sources[pds] = true
		d.SourceRevisions[pds] = uint64(i)
		d.Jobs[j.ID] = j
	}
	for i := range rejections {
		r := SnapshotRejection{PDS: "https://pds0.example.com", PolicyRevision: 1, DID: fmt.Sprintf("did:plc:%024d", i), ListedRevision: "rev", Kind: directPDSSnapshotRejectionKind, Code: "invalid", RejectedAt: now}
		d.SnapshotRejections[snapshotRejectionStoredKey(r.PDS, r.PolicyRevision, r.DID, r.ListedRevision, r.Kind)] = r
	}
	return d
}
