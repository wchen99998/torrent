//go:build cgo && !nosqlite
// +build cgo,!nosqlite

package storage

import (
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/go-quicktest/qt"

	"github.com/anacrolix/torrent/metainfo"
)

func TestSqlitePieceCompletionDeleteTorrent(t *testing.T) {
	pc, err := NewSqlitePieceCompletion(t.TempDir())
	qt.Assert(t, qt.IsNil(err))
	defer func() { qt.Assert(t, qt.IsNil(pc.Close())) }()

	ihA := metainfo.Hash{1}
	ihB := metainfo.Hash{2}
	qt.Assert(t, qt.IsNil(pc.Set(metainfo.PieceKey{InfoHash: ihA, Index: 0}, g.Some(true))))
	qt.Assert(t, qt.IsNil(pc.Set(metainfo.PieceKey{InfoHash: ihA, Index: 1}, g.Some(false))))
	qt.Assert(t, qt.IsNil(pc.Set(metainfo.PieceKey{InfoHash: ihB, Index: 0}, g.Some(true))))

	qt.Assert(t, qt.IsNil(pc.DeleteTorrent(ihA)))

	cA0, err := pc.Get(metainfo.PieceKey{InfoHash: ihA, Index: 0})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(cA0.Ok))

	cA1, err := pc.Get(metainfo.PieceKey{InfoHash: ihA, Index: 1})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsFalse(cA1.Ok))

	cB0, err := pc.Get(metainfo.PieceKey{InfoHash: ihB, Index: 0})
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.IsTrue(cB0.Ok))
	qt.Check(t, qt.IsTrue(cB0.Complete))
}
