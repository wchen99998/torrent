package torrent

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/go-quicktest/qt"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

func buildTestMetaInfoBytes(t *testing.T, root string, pieceLen int64) ([]byte, *metainfo.MetaInfo) {
	t.Helper()
	info := metainfo.Info{PieceLength: pieceLen}
	qt.Assert(t, qt.IsNil(info.BuildFromFilePath(root)))
	infoBytes, err := bencode.Marshal(info)
	qt.Assert(t, qt.IsNil(err))
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	var buf bytes.Buffer
	qt.Assert(t, qt.IsNil(mi.Write(&buf)))
	return buf.Bytes(), mi
}

func newLoopbackTestClient(t *testing.T, dir string, seed bool) *Client {
	t.Helper()
	cfg := NewDefaultClientConfig()
	cfg.DataDir = dir
	cfg.ListenHost = LoopbackListenHost
	cfg.ListenPort = 0
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisableUTP = true
	cfg.NoDefaultPortForwarding = true
	cfg.Seed = seed
	cfg.DisableSmartBanning = !seed
	cfg.Slogger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if !seed {
		st := storage.NewFileOpts(storage.NewFileClientOpts{
			ClientBaseDir:   dir,
			PieceCompletion: storage.NewMapPieceCompletion(),
			UsePartFiles:    g.Some(false),
			DisableMmap:     true,
			KeepFileModes:   true,
			Logger:          cfg.Slogger,
		})
		t.Cleanup(func() { _ = st.Close() })
		cfg.DefaultStorage = st
	}
	cl, err := NewClient(cfg)
	qt.Assert(t, qt.IsNil(err))
	t.Cleanup(func() { cl.Close() })
	return cl
}

func TestConsumerAPIsEndToEnd(t *testing.T) {
	tmp := t.TempDir()
	seedDir := filepath.Join(tmp, "seed")
	leechDir := filepath.Join(tmp, "leech")
	root := filepath.Join(seedDir, "bundle")
	qt.Assert(t, qt.IsNil(os.MkdirAll(root, 0o755)))
	alpha := bytes.Repeat([]byte("alpha-"), 32)
	beta := bytes.Repeat([]byte("beta-"), 32)
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(root, "alpha.txt"), alpha, 0o644)))
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(root, "beta.txt"), beta, 0o644)))

	miBytes, mi := buildTestMetaInfoBytes(t, root, 64)
	parsedMI, parsedInfo, spec, err := ParseMetaInfoBytes(miBytes)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNotNil(parsedMI))
	qt.Assert(t, qt.Equals(parsedInfo.Name, "bundle"))
	qt.Assert(t, qt.Equals(spec.InfoHash, mi.HashInfoBytes()))

	seeder := newLoopbackTestClient(t, seedDir, true)
	seedTor, err := seeder.AddTorrent(mi)
	qt.Assert(t, qt.IsNil(err))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = seedTor.WaitInfo(ctx)
	qt.Assert(t, qt.IsNil(err))
	seedTor.DownloadAll()
	for _, f := range seedTor.Files() {
		qt.Assert(t, qt.IsNil(f.WaitVerifiedComplete(ctx)))
	}

	var peerAddrs []string
	for _, addr := range seeder.ListenAddrs() {
		if addr.Network() == "tcp" {
			peerAddrs = append(peerAddrs, addr.String())
		}
	}
	qt.Assert(t, qt.Not(qt.HasLen(peerAddrs, 0)))

	leecher := newLoopbackTestClient(t, leechDir, false)
	leechTor, _, err := leecher.AddTorrentSpec(spec)
	qt.Assert(t, qt.IsNil(err))
	_, err = leechTor.WaitInfo(ctx)
	qt.Assert(t, qt.IsNil(err))
	leechTor.AddPeerAddrs(peerAddrs)

	files := leechTor.Files()
	qt.Assert(t, qt.HasLen(files, 2))
	files[0].Download()
	qt.Assert(t, qt.IsNil(files[0].WaitVerifiedComplete(ctx)))
	qt.Assert(t, qt.IsTrue(files[0].VerifiedComplete()))
	qt.Assert(t, qt.Equals(files[0].VerifiedBytesCompleted(), files[0].Length()))

	// Snapshot assertions (under rLockDomain).
	snaps := leechTor.FileSnapshots()
	qt.Assert(t, qt.HasLen(snaps, 2))
	qt.Assert(t, qt.Equals(snaps[0].VerifiedCompleted, files[0].Length()))
	qt.Assert(t, qt.IsFalse(snaps[0].Released))

	peers := leechTor.PeerSnapshots()
	qt.Assert(t, qt.Not(qt.HasLen(peers, 0)))
	qt.Assert(t, qt.IsTrue(peers[0].Seeder))
	qt.Assert(t, qt.Not(qt.HasLen(peers[0].RemoteBitfield, 0)))

	// CloseWriter + ReleaseStorage preserves boundary piece so file 1 still completes cleanly.
	qt.Assert(t, qt.IsNil(files[0].CloseWriter()))
	qt.Assert(t, qt.IsNil(files[0].ReleaseStorage()))
	qt.Assert(t, qt.IsTrue(files[0].Released()))

	snaps = leechTor.FileSnapshots()
	qt.Assert(t, qt.IsTrue(snaps[0].Released))

	files[1].Download()
	qt.Assert(t, qt.IsNil(files[1].WaitVerifiedComplete(ctx)))
	gotBeta, err := os.ReadFile(filepath.Join(leechDir, "bundle", "beta.txt"))
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.DeepEquals(gotBeta, beta))
}

func TestBEP27PrivateTorrentLtepAndAdmissionGuards(t *testing.T) {
	cl := newLoopbackTestClient(t, t.TempDir(), false)
	priv := true
	info := metainfo.Info{
		Name:        "priv.bin",
		Length:      4,
		PieceLength: 4,
		Pieces:      make([]byte, metainfo.HashSize),
		Private:     &priv,
	}
	infoBytes, err := bencode.Marshal(info)
	qt.Assert(t, qt.IsNil(err))
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	tor, err := cl.AddTorrent(mi)
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsTrue(tor.Private()))
	qt.Assert(t, qt.IsFalse(tor.peerExchangeEnabled()))

	// addBuiltinLtepProtocols(false) must not advertise ut_pex.
	pc := &PeerConn{t: tor}
	pc.addBuiltinLtepProtocols(tor.peerExchangeEnabled())
	_, hasPex := pc.LocalLtepProtocolMap.toSupportedExtensionDict()["ut_pex"]
	qt.Assert(t, qt.IsFalse(hasPex))

	// Lock-held addPeer must reject LPD/DHT/PEX peers on private torrents.
	cl.lock()
	for _, src := range []PeerSource{PeerSourceLPD, PeerSourcePex, PeerSourceDhtGetPeers, PeerSourceDhtAnnouncePeer} {
		added := tor.addPeer(PeerInfo{Addr: StringAddr("127.0.0.1:6881"), Source: src})
		qt.Check(t, qt.IsFalse(added))
	}
	cl.unlock()
}
