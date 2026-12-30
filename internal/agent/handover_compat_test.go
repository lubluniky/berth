package agent

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"
)

// Exercise omitempty and omitzero even on fields no live test happens to set.
// Use one element per collection and the same synthetic key in every map.
func fillHandover(v reflect.Value) {
	switch v.Type() {
	case reflect.TypeFor[time.Time]():
		v.Set(reflect.ValueOf(time.Unix(1, 0).UTC()))
		return
	case reflect.TypeFor[json.RawMessage]():
		v.SetBytes([]byte("1")) // the runtime reads its own opaque payload
		return
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Field(i); f.CanSet() {
				fillHandover(f)
			}
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fillHandover(v.Elem())
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fillHandover(v.Index(0))
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		k, x := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fillHandover(k)
		fillHandover(x)
		v.SetMapIndex(k, x)
	case reflect.String:
		v.SetString("x")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1)
	default:
		panic("fillHandover: unsupported " + v.Type().String())
	}
}

// Use the real transfer path for the API objects shared with the client
// and the record. They may have client-only fields that must stay on the old side.
func fullHandover(t *testing.T) *handover {
	t.Helper()
	h := new(handover)
	fillHandover(reflect.ValueOf(h).Elem())
	h.Format = handoverFormat
	h.Boxes[0].Box.ID, h.Boxes[0].Spec.ID = "s1-abcdef", "s1-abcdef"
	a, _, _ := setup(t, newRT())
	b := h.Boxes[0].Box
	done := h.Boxes[0].Commands[0].Done
	a.boxes[b.ID] = &boxState{Box: b, mine: &execState{done: done}, tally: tally{all: h.Boxes[0].Tally.All, next: h.Boxes[0].Tally.Next}}
	a.waiters["x"] = &waiter{Waiter: h.Waiters[0].Waiter, ask: h.Waiters[0].Ask}
	a.mu.Lock()
	sent, err := a.stateLocked(nil)
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	h.Boxes[0].Box = sent.Boxes[0].Box
	h.Boxes[0].Tally.All, h.Boxes[0].Tally.Next = sent.Boxes[0].Tally.All, sent.Boxes[0].Tally.Next
	// For this see TestFilesFirstCanGoBack.
	h.Boxes[0].Commands[0].Waited = older(h.Boxes[0].Commands[0].Waited)
	h.Boxes[0].Commands[0].Done = sent.Boxes[0].Commands[0].Done
	if done.CoreRule == "" || done.TimeoutS == 0 || done.SendCoreS == nil {
		t.Fatal("handover changed the original record")
	}
	h.Waiters[0].Waiter, h.Waiters[0].Ask = sent.Waiters[0].Waiter, sent.Waiters[0].Ask
	return h
}

// The fixture is json.MarshalIndent(fullHandover(t), "", "  ") from
// e157544. Its keys, including those in array elements and map values,
// are the rollback contract. Change it only when retiring that reader.
func rollbackType(sample any) reflect.Type {
	switch x := sample.(type) {
	case map[string]any:
		fields := make([]reflect.StructField, 0, len(x))
		for _, name := range slices.Sorted(maps.Keys(x)) {
			fields = append(fields, reflect.StructField{
				Name: fmt.Sprintf("Field%d", len(fields)),
				Type: rollbackType(x[name]),
				Tag:  reflect.StructTag(fmt.Sprintf("json:%q", name)),
			})
		}
		return reflect.StructOf(fields)
	case []any:
		return reflect.SliceOf(rollbackType(x[0]))
	default:
		return reflect.TypeOf(sample)
	}
}

func TestHandoverPreferRollback(t *testing.T) {
	a, _, _ := setup(t, newRT())
	q := late("waiting", 4)
	q.CoresNow, q.Prefer = true, true
	w := &waiter{ask: &q}
	a.waiters[q.RequestID] = w
	a.mu.Lock()
	h, err := a.stateLocked(nil)
	a.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	checkRollback(t, h)
	if !q.Prefer || w.ask != &q {
		t.Fatal("changed the live preference")
	}
	want := q
	want.Prefer = false
	if len(h.Waiters) != 1 || !reflect.DeepEqual(h.Waiters[0].Ask, &want) {
		t.Fatalf("lost or changed the waiting request: %+v", h.Waiters)
	}
}

func TestHandoverRollbackFields(t *testing.T) {
	h := fullHandover(t)
	// The one field an older reader rejects on purpose: it is there only while the
	// machine is short of memory, and the file memory-steps-off takes it away.
	h.Steps = memorySteps{}
	checkRollback(t, h)
}

func checkRollback(t *testing.T, h *handover) {
	t.Helper()
	fields, err := os.ReadFile("testdata/handover-e157544.json")
	if err != nil {
		t.Fatal(err)
	}
	var sample any
	if err := json.Unmarshal(fields, &sample); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(reflect.New(rollbackType(sample)).Interface()); err != nil {
		t.Fatalf("e157544 cannot read the handover: %v", err)
	}
}
