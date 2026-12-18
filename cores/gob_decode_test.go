package cores

import (
	"net"
	"net/rpc"
	"testing"

	"github.com/cgrates/birpc"
	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

type profileSv struct{}

func (profileSv) Remove(_ *context.Context, arg *utils.TenantIDWithAPIOpts, reply *string) error {
	*reply = arg.ID
	return nil
}

// A gob message the argument cannot take (flat fields for an embedded *utils.TenantID) fails its request and its
// connection; the engine keeps serving others.
func TestAGobMessageThatCannotBeDecodedLeavesTheEngineServing(t *testing.T) {
	srv := birpc.NewServer()
	svc, err := birpc.NewService(profileSv{}, "ProfileSv", true)
	if err != nil {
		t.Fatal(err)
	}
	srv.Register(svc)
	dial := func() *rpc.Client {
		server, client := net.Pipe()
		go srv.ServeCodec(newCapsGOBCodec(server, engine.NewCaps(0, utils.MetaBusy), nil))
		return rpc.NewClient(client)
	}
	bad := dial()
	defer bad.Close()
	var reply string
	type flat struct{ Tenant, ID string }
	if err := bad.Call("ProfileSv.Remove", &flat{"cgrates.org", "p"}, &reply); err == nil {
		t.Fatal("a message decoded through a nil embedded pointer was taken")
	}
	good := dial()
	defer good.Close()
	type nested struct{ TenantID *flat }
	if err := good.Call("ProfileSv.Remove", &nested{&flat{"cgrates.org", "p"}}, &reply); err != nil || reply != "p" {
		t.Fatalf("next request answered %q, %v", reply, err)
	}
}
