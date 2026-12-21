package filesync

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/moby/buildkit/session"
	"github.com/moby/buildkit/session/testutil"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"github.com/tonistiigi/fsutil"
	"golang.org/x/sync/errgroup"
)

// earth-specific: NewFSSyncMultiTarget's outdirFunc/progress/onFile must reach
// SyncTarget. Upstream's SyncTarget.Add only copies f/outdir, so a merge that
// drops the fork fields from Add sends the directory to the file writer and
// never calls the callbacks.
func TestFSSyncMultiTargetOutdirFuncAndCallbacks(t *testing.T) {
	t.Parallel()

	srcDir := t.TempDir()
	srcFS, err := fsutil.NewFS(srcDir)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "foo"), []byte("content1"), 0600))
	destDir := t.TempDir()

	var mu sync.Mutex
	var gotMeta map[string]string
	gotFiles := map[string]int64{}
	var progressDone bool

	target := NewFSSyncMultiTarget(
		func(map[string]string) (io.WriteCloser, error) {
			return nil, errors.New("file writer must not be used when outdirFunc returns a dir")
		},
		func(md map[string]string) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			gotMeta = md
			return destDir, nil
		},
		func(_ int, done bool) {
			mu.Lock()
			defer mu.Unlock()
			progressDone = progressDone || done
		},
		func(p string, size int64) {
			mu.Lock()
			defer mu.Unlock()
			gotFiles[p] = size
		},
	)

	s, err := session.NewSession(context.TODO(), "earth")
	require.NoError(t, err)
	s.Allow(target)

	m, err := session.NewManager(&session.ManagerOpt{
		HealthFrequency:       1 * time.Second,
		HealthTimeout:         10 * time.Second,
		HealthAllowedFailures: 1,
	})
	require.NoError(t, err)

	dialer := session.Dialer(testutil.TestStream(testutil.Handler(m.HandleConn)))

	eg, ctx := errgroup.WithContext(context.Background())
	eg.Go(func() error {
		return s.Run(ctx, dialer)
	})
	eg.Go(func() (reterr error) {
		defer func() {
			if err := s.Close(); reterr == nil {
				reterr = err
			}
		}()
		c, err := m.Get(ctx, s.ID(), false)
		if err != nil {
			return err
		}
		return CopyToCallerWithMeta(ctx, map[string]string{"dest": "out"}, srcFS, c, nil)
	})
	require.NoError(t, eg.Wait())

	dt, err := os.ReadFile(filepath.Join(destDir, "foo"))
	require.NoError(t, err)
	require.Equal(t, "content1", string(dt))

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, map[string]string{"dest": "out"}, gotMeta)
	require.Equal(t, map[string]int64{"foo": 8}, gotFiles)
	require.True(t, progressDone, "progress callback never reported done")
}
