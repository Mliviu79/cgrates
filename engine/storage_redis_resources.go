// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// A resource is kept in Redis as a hash: the resource itself without its usages (what was posted included) under
// redisResourceField, and each usage on its own under redisUsageField and its ID. Recording or clearing a usage
// writes that usage and the head only, so what a change costs does not grow with the usages held.
const (
	redisResourceField = "*resource"
	redisUsageField    = "u:"
)

// resourceHead is a resource as its head field holds it: the rest is its key and the usages' own fields.
type resourceHead struct {
	Posted float64 `json:",omitempty"`
}

func headOf(r *Resource) *resourceHead { return &resourceHead{Posted: r.Posted} }

// resourceUsage is a usage as its field holds it: its tenant is the key's and its ID the field's, so neither is
// written with every change of it.
type resourceUsage struct {
	ExpiryTime time.Time `json:",omitempty"`
	Units      float64   `json:",omitempty"`
	Covered    float64   `json:",omitempty"`
	Captured   float64   `json:",omitempty"`
	Settling   bool      `json:",omitempty"`
}

func usageOf(ru *ResourceUsage) *resourceUsage {
	return &resourceUsage{ExpiryTime: ru.ExpiryTime, Units: ru.Units, Covered: ru.Covered, Captured: ru.Captured,
		Settling: ru.Settling}
}

func (rs *RedisStorage) GetResourceDrv(tenant, id string) (*Resource, error) {
	key := utils.ResourcesPrefix + utils.ConcatenatedKey(tenant, id)
	var changes []*pendingResource
	if rs.deferred != nil {
		changes = rs.deferred.resource(key)
	}
	var r *Resource
	usages := map[string]*ResourceUsage{}
	if len(changes) == 0 || !changes[0].whole {
		fields, err := rs.client.Do(context.Background(), rs.client.B().Hgetall().Key(key).Build()).AsStrMap()
		if err != nil {
			return nil, err
		}
		if head, has := fields[redisResourceField]; has {
			var h resourceHead
			if err := rs.ms.Unmarshal([]byte(head), &h); err != nil {
				return nil, err
			}
			r = &Resource{Tenant: tenant, ID: id, Posted: h.Posted}
		}
		for field, value := range fields {
			uID, ok := strings.CutPrefix(field, redisUsageField)
			if !ok {
				continue
			}
			var u resourceUsage
			if err := rs.ms.Unmarshal([]byte(value), &u); err != nil {
				return nil, err
			}
			usages[uID] = &ResourceUsage{Tenant: tenant, ID: uID, ExpiryTime: u.ExpiryTime, Units: u.Units,
				Covered: u.Covered, Captured: u.Captured, Settling: u.Settling}
		}
	}
	for _, c := range changes { // what is not stored yet, on top of what is
		if c.whole {
			r = nil
			clear(usages)
		}
		if c.head != nil {
			head := *c.head // a copy: the pending one is the checkpoint's
			r = &head
		}
		for id, ru := range c.set {
			cp := *ru // a copy: the pending one is the checkpoint's
			usages[id] = &cp
		}
		for id := range c.gone {
			delete(usages, id)
		}
	}
	if r == nil {
		return nil, utils.ErrNotFound
	}
	r.Usages = usages
	r.TTLIdx = nil
	for id, ru := range usages {
		if !ru.ExpiryTime.IsZero() {
			r.TTLIdx = append(r.TTLIdx, id)
		}
	}
	slices.SortFunc(r.TTLIdx, func(a, b string) int {
		return r.Usages[a].ExpiryTime.Compare(r.Usages[b].ExpiryTime)
	})
	r.Stored()
	return r, nil
}

// allowanceWriter is a MoneyWriter that stores the resources an AllowanceStep changed in the money's one write.
type allowanceWriter interface{ storesAllowancesWithMoney() }

func (rs *RedisStorage) storesAllowancesWithMoney() {}

// resourceChanges is what storing r writes: whether its key is rewritten whole, the head and changed usages as field
// and value pairs, and the fields of the usages gone.
func (rs *RedisStorage) resourceChanges(r *Resource) (whole bool, set, gone []string, err error) {
	ids, known := r.Changed()
	if !known {
		ids = slices.Collect(maps.Keys(r.Usages))
	}
	if !known || r.headChanged { // the head is Posted: written whole, or when it changed
		head, err := rs.ms.Marshal(headOf(r))
		if err != nil {
			return false, nil, nil, err
		}
		set = []string{redisResourceField, string(head)}
	}
	for _, id := range ids {
		ru, has := r.Usages[id]
		if !has {
			gone = append(gone, redisUsageField+id)
			continue
		}
		value, err := rs.ms.Marshal(usageOf(ru))
		if err != nil {
			return false, nil, nil, err
		}
		set = append(set, redisUsageField+id, string(value))
	}
	return !known, set, gone, nil
}

// redisResourceArgs appends r's changes to a money write's arguments (redisMoneyWrite).
func (rs *RedisStorage) redisResourceArgs(args []string, r *Resource) ([]string, error) {
	whole, set, gone, err := rs.resourceChanges(r)
	if err != nil {
		return nil, err
	}
	replace, expire := "0", "0"
	if whole {
		replace = "1"
	}
	if r.expiryUnstored() {
		expire = strconv.FormatInt(r.keepUntil.UnixMilli(), 10)
	}
	args = append(args, replace, expire, strconv.Itoa(len(set)/2))
	args = append(args, set...)
	args = append(args, strconv.Itoa(len(gone)))
	return append(args, gone...), nil
}

// SetResourceDrv writes the usages that changed since the resource was loaded or stored, or the whole resource when
// that is not known; in one transaction either way.
func (rs *RedisStorage) SetResourceDrv(r *Resource) error { return rs.SetResourcesDrv([]*Resource{r}) }

// SetResourcesDrv writes resources as SetResourceDrv does, all in one MULTI: the resources one allocation matched
// are stored together, in one round trip.
func (rs *RedisStorage) SetResourcesDrv(resources []*Resource) error {
	if rs.deferred != nil {
		for _, r := range resources {
			rs.deferred.putResource(utils.ResourcesPrefix+r.TenantID(), pendingResourceOf(r))
		}
		return nil
	}
	cmds := rueidis.Commands{rs.client.B().Multi().Build()}
	for _, r := range resources {
		key := utils.ResourcesPrefix + r.TenantID()
		whole, fields, gone, err := rs.resourceChanges(r)
		if err != nil {
			return err
		}
		set := rs.client.B().Hset().Key(key).FieldValue()
		for i := 0; i < len(fields); i += 2 {
			set = set.FieldValue(fields[i], fields[i+1])
		}
		if whole {
			cmds = append(cmds, rs.client.B().Del().Key(key).Build())
		}
		if len(fields) != 0 {
			cmds = append(cmds, set.Build())
		}
		if len(gone) != 0 {
			cmds = append(cmds, rs.client.B().Hdel().Key(key).Field(gone...).Build())
		}
		if r.expiryUnstored() { // a window's record goes once usage reported late can no longer reach it
			cmds = append(cmds, rs.client.B().Pexpireat().Key(key).MillisecondsTimestamp(r.keepUntil.UnixMilli()).
				Build())
		}
	}
	cmds = append(cmds, rs.client.B().Exec().Build())
	resps := rs.client.DoMulti(context.Background(), cmds...)
	for _, resp := range resps {
		if err := resp.Error(); err != nil {
			return err
		}
	}
	done, err := resps[len(resps)-1].ToArray() // each queued command's own answer
	if err != nil {
		return err
	}
	for _, resp := range done {
		if err := resp.Error(); err != nil {
			return err
		}
	}
	return nil
}
