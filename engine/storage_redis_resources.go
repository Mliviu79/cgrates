// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"maps"
	"slices"
	"strings"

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

func (rs *RedisStorage) GetResourceDrv(tenant, id string) (*Resource, error) {
	ctx := context.Background()
	fields, err := rs.client.Do(ctx, rs.client.B().Hgetall().Key(utils.ResourcesPrefix+
		utils.ConcatenatedKey(tenant, id)).Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	head, has := fields[redisResourceField]
	if !has {
		return nil, utils.ErrNotFound
	}
	var r *Resource
	if err := rs.ms.Unmarshal([]byte(head), &r); err != nil {
		return nil, err
	}
	r.Usages = make(map[string]*ResourceUsage, len(fields)-1)
	r.TTLIdx = nil
	for field, value := range fields {
		uID, ok := strings.CutPrefix(field, redisUsageField)
		if !ok {
			continue
		}
		var ru *ResourceUsage
		if err := rs.ms.Unmarshal([]byte(value), &ru); err != nil {
			return nil, err
		}
		r.Usages[uID] = ru
		if !ru.ExpiryTime.IsZero() {
			r.TTLIdx = append(r.TTLIdx, uID)
		}
	}
	slices.SortFunc(r.TTLIdx, func(a, b string) int {
		return r.Usages[a].ExpiryTime.Compare(r.Usages[b].ExpiryTime)
	})
	r.Stored()
	return r, nil
}

// SetResourceDrv writes the usages that changed since the resource was loaded or stored, or the whole resource when
// that is not known; in one transaction either way.
func (rs *RedisStorage) SetResourceDrv(r *Resource) error { return rs.SetResourcesDrv([]*Resource{r}) }

// SetResourcesDrv writes resources as SetResourceDrv does, all in one MULTI: the resources one allocation matched
// are stored together, in one round trip.
func (rs *RedisStorage) SetResourcesDrv(resources []*Resource) error {
	cmds := rueidis.Commands{rs.client.B().Multi().Build()}
	for _, r := range resources {
		key := utils.ResourcesPrefix + r.TenantID()
		head, err := rs.ms.Marshal(&Resource{Tenant: r.Tenant, ID: r.ID, Posted: r.Posted})
		if err != nil {
			return err
		}
		ids, known := r.Changed()
		if !known {
			ids = slices.Collect(maps.Keys(r.Usages))
		}
		set := rs.client.B().Hset().Key(key).FieldValue().FieldValue(redisResourceField, string(head))
		var gone []string
		for _, id := range ids {
			ru, has := r.Usages[id]
			if !has {
				gone = append(gone, redisUsageField+id)
				continue
			}
			value, err := rs.ms.Marshal(ru)
			if err != nil {
				return err
			}
			set = set.FieldValue(redisUsageField+id, string(value))
		}
		if !known {
			cmds = append(cmds, rs.client.B().Del().Key(key).Build())
		}
		cmds = append(cmds, set.Build())
		if len(gone) != 0 {
			cmds = append(cmds, rs.client.B().Hdel().Key(key).Field(gone...).Build())
		}
		if !r.keepUntil.IsZero() { // a window's record goes once usage reported late can no longer reach it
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
