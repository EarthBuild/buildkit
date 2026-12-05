package llb

import (
	"context"
	"testing"

	"github.com/moby/buildkit/solver/pb"
	"github.com/stretchr/testify/require"
)

// earth-specific: socket mounts and CDI devices share ExecInfo and the
// state.go copy-through; a merge that drops either side must fail here.
func TestExecSocketAndCDIDevice(t *testing.T) {
	t.Parallel()

	st := Image("foo").Run(
		Shlex("args"),
		SocketTarget("sock", "/run/s.sock", 0o600, 1, 2),
		AddCDIDevice(CDIDeviceName("vendor.com/gpu=0")),
	).Root()
	def, err := st.Marshal(context.TODO())
	require.NoError(t, err)

	_, arr := parseDef(t, def.Def)
	exec := arr[len(arr)-2].GetExec()
	require.NotNil(t, exec)

	var sock *pb.Mount
	for _, m := range exec.Mounts {
		if m.MountType == pb.MountType_SOCKET {
			sock = m
		}
	}
	require.NotNil(t, sock, "socket mount missing")
	require.Equal(t, "/run/s.sock", sock.Dest)
	so := sock.GetSockOpt()
	require.Equal(t, "sock", so.GetID())
	require.Equal(t, []uint32{1, 2, 0o600}, []uint32{so.GetUid(), so.GetGid(), so.GetMode()})

	require.Len(t, exec.CdiDevices, 1)
	require.Equal(t, "vendor.com/gpu=0", exec.CdiDevices[0].Name)
}
