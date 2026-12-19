// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"bytes"
	"reflect"
	"testing"
	"time"
)

// fillAll sets every exported field of the struct v points to, nested structs, pointers, slices and maps included, to
// a value other than zero.
func fillAll(v reflect.Value, depth int) {
	switch v.Kind() {
	case reflect.Pointer:
		if depth > 4 {
			return
		}
		v.Set(reflect.New(v.Type().Elem()))
		fillAll(v.Elem(), depth+1)
	case reflect.Struct:
		if v.Type() == reflect.TypeFor[time.Time]() {
			v.Set(reflect.ValueOf(time.Date(2026, 12, 19, 1, 2, 3, 4, time.UTC)))
			return
		}
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				fillAll(v.Field(i), depth)
			}
		}
	case reflect.Slice:
		if depth > 4 {
			return
		}
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
		fillAll(v.Index(0), depth+1)
	case reflect.Map:
		if depth > 4 {
			return
		}
		v.Set(reflect.MakeMap(v.Type()))
		k, e := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fillAll(k, depth+1)
		fillAll(e, depth+1)
		v.SetMapIndex(k, e)
	case reflect.String:
		v.SetString("x" + v.Type().Name())
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(7)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(7)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1.25)
	case reflect.Interface:
		v.Set(reflect.ValueOf("any"))
	}
}

// The generated msgpack code of the money record types (money_codecgen.go, go generate) writes what encoding by
// reflection writes, every field included: a field added to one of them without generating the code again fails here
// rather than being left out of the stored records.
func TestGeneratedMoneyCodecWritesEveryField(t *testing.T) {
	ms := NewCodecMsgpackMarshaler()
	for name, pair := range map[string]struct{ generated, reflected any }{
		"MoneyRecord":    {new(MoneyRecord), new(reflectedMoneyRecord)},
		"CallCost":       {new(CallCost), new(reflectedCallCost)},
		"AccountSummary": {new(AccountSummary), new(reflectedAccountSummary)},
		"BalanceSummary": {new(BalanceSummary), new(reflectedBalanceSummary)},
		"AllowanceDone":  {new(AllowanceDone), new(reflectedAllowanceDone)},
		"PricedDone":     {new(PricedDone), new(reflectedPricedDone)},
		"TimeSpan":       {new(TimeSpan), new(reflectedTimeSpan)},
	} {
		fillAll(reflect.ValueOf(pair.generated).Elem(), 0)
		reflect.ValueOf(pair.reflected).Elem().Set(reflect.ValueOf(pair.generated).Elem().Convert(
			reflect.TypeOf(pair.reflected).Elem()))
		gen, err := ms.Marshal(pair.generated)
		if err != nil {
			t.Fatal(name, err)
		}
		refl, err := ms.Marshal(pair.reflected)
		if err != nil {
			t.Fatal(name, err)
		}
		if !bytes.Equal(gen, refl) {
			t.Errorf("%s: generated code writes %d bytes, reflection %d: generate it again (go generate)", name,
				len(gen), len(refl))
		}
		back := reflect.New(reflect.TypeOf(pair.generated).Elem())
		if err := ms.Unmarshal(gen, back.Interface()); err != nil {
			t.Fatal(name, err)
		}
		again, _ := ms.Marshal(back.Interface())
		if !bytes.Equal(again, gen) {
			t.Errorf("%s: what the generated code reads is not what it wrote", name)
		}
	}
}

// the same types without their generated methods: encoded by reflection
type (
	reflectedMoneyRecord    MoneyRecord
	reflectedCallCost       CallCost
	reflectedAccountSummary AccountSummary
	reflectedBalanceSummary BalanceSummary
	reflectedAllowanceDone  AllowanceDone
	reflectedPricedDone     PricedDone
	reflectedTimeSpan       TimeSpan
)
