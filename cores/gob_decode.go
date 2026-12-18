package cores

import (
	"fmt"

	"github.com/cgrates/birpc"
)

// gob panics, instead of failing, when a message names a field inside a nil embedded pointer of the argument
// ("reflect: indirection through nil pointer to embedded struct", e.g. flat Tenant and ID sent to an argument that
// embeds *utils.TenantID). Unrecovered, one client's message stops the engine. The decoder turns that panic into
// the request's error: the connection is closed and the engine serves on.

type gobServerCodec struct{ birpc.ServerCodec }

func (c gobServerCodec) ReadRequestBody(x any) (err error) {
	defer decodePanic(&err)
	return c.ServerCodec.ReadRequestBody(x)
}

type gobBirpcCodec struct{ birpc.BirpcCodec }

func (c gobBirpcCodec) ReadRequestBody(x any) (err error) {
	defer decodePanic(&err)
	return c.BirpcCodec.ReadRequestBody(x)
}

func (c gobBirpcCodec) ReadResponseBody(x any) (err error) {
	defer decodePanic(&err)
	return c.BirpcCodec.ReadResponseBody(x)
}

func decodePanic(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("decode gob body: %v", r)
	}
}
