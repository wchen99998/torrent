package requestStrategy

import (
	"testing"
	"unique"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/types"
	"github.com/bradfitz/iter"
)

func benchmarkPieceRequestOrder[B Btree](
	b *testing.B,
	// Initialize the next run, and return a Btree
	newBtree func() B,
	// Set any path hinting for the specified piece
	hintForPiece func(index int),
	numPieces int,
) {
	b.ReportAllocs()
	zeroHashHandle := unique.Make(metainfo.Hash{})
	for b.Loop() {
		pro := NewPieceOrder(newBtree(), numPieces)
		state := PieceRequestOrderState{}
		doPieces := func(m func(PieceRequestOrderKey) bool) {
			for i := range iter.N(numPieces) {
				key := PieceRequestOrderKey{
					Index:    i,
					InfoHash: zeroHashHandle,
				}
				hintForPiece(i)
				m(key)
			}
		}
		doPieces(func(key PieceRequestOrderKey) bool {
			return !pro.Add(key, state).Ok
		})
		state.Availability++
		doPieces(func(key PieceRequestOrderKey) bool {
			pro.Update(key, state)
			return true
		})
		pro.tree.Scan(func(item PieceRequestOrderItem) bool {
			return true
		})
		doPieces(func(key PieceRequestOrderKey) bool {
			state.Priority = piecePriority(key.Index / 4)
			pro.Update(key, state)
			return true
		})
		pro.tree.Scan(func(item PieceRequestOrderItem) bool {
			return item.Key.Index < 1000
		})
		state.Priority = 0
		state.Availability++
		doPieces(func(key PieceRequestOrderKey) bool {
			pro.Update(key, state)
			return true
		})
		pro.tree.Scan(func(item PieceRequestOrderItem) bool {
			return item.Key.Index < 1000
		})
		state.Availability--
		doPieces(func(key PieceRequestOrderKey) bool {
			pro.Update(key, state)
			return true
		})
		doPieces(pro.Delete)
		if pro.Len() != 0 {
			b.FailNow()
		}
	}
}

func zero[T any](t *T) {
	var zt T
	*t = zt
}

func BenchmarkPieceRequestOrder(b *testing.B) {
	const numPieces = 2000
	b.Run("TidwallBtree", func(b *testing.B) {
		b.Run("NoPathHints", func(b *testing.B) {
			benchmarkPieceRequestOrder(b, NewTidwallBtree, func(int) {}, numPieces)
		})
		b.Run("SharedPathHint", func(b *testing.B) {
			var pathHint PieceRequestOrderPathHint
			var btree *tidwallBtree
			benchmarkPieceRequestOrder(
				b, func() *tidwallBtree {
					zero(&pathHint)
					btree = NewTidwallBtree()
					btree.PathHint = &pathHint
					return btree
				}, func(int) {}, numPieces,
			)
		})
		b.Run("PathHintPerPiece", func(b *testing.B) {
			pathHints := make([]PieceRequestOrderPathHint, numPieces)
			var btree *tidwallBtree
			benchmarkPieceRequestOrder(
				b, func() *tidwallBtree {
					btree = NewTidwallBtree()
					return btree
				}, func(index int) {
					btree.PathHint = &pathHints[index]
				}, numPieces,
			)
		})
	})
	b.Run("AjwernerBtree", func(b *testing.B) {
		benchmarkPieceRequestOrder(b, NewAjwernerBtree, func(index int) {}, numPieces)
	})
}

func TestPieceOrderRanksUnavailableAfterAvailable(t *testing.T) {
	pro := NewPieceOrder(NewTidwallBtree(), 2)
	key0 := PieceRequestOrderKey{Index: 0}
	key1 := PieceRequestOrderKey{Index: 1}
	pro.Add(key0, PieceRequestOrderState{Priority: types.PiecePriorityNormal, Availability: 0})
	pro.Add(key1, PieceRequestOrderState{Priority: types.PiecePriorityNormal, Availability: 1})
	var got []int
	for item := range pro.Iter {
		got = append(got, item.Key.Index)
	}
	if len(got) != 2 || got[0] != 1 || got[1] != 0 {
		t.Fatalf("unexpected piece order: %v, want [1 0]", got)
	}
}

type fakeRequestTorrent struct {
	pieceLen int64
	avail    map[int]int
}

func (f fakeRequestTorrent) PieceLength() int64            { return f.pieceLen }
func (f fakeRequestTorrent) PieceRequest(int) bool         { return true }
func (f fakeRequestTorrent) PieceCountUnverified(int) bool { return true }
func (f fakeRequestTorrent) PieceAvailability(i int) int   { return f.avail[i] }

type fakeRequestInput struct {
	t                  fakeRequestTorrent
	maxUnverifiedBytes int64
}

func (f fakeRequestInput) Torrent(metainfo.Hash) Torrent { return f.t }
func (f fakeRequestInput) Capacity() (int64, bool)       { return 0, false }
func (f fakeRequestInput) MaxUnverifiedBytes() int64     { return f.maxUnverifiedBytes }

func TestGetRequestablePiecesUnavailablePartialDoesNotStarveAvailable(t *testing.T) {
	const pieceLen = 4 << 20
	ihHandle := unique.Make(metainfo.Hash{1})
	pro := NewPieceOrder(NewTidwallBtree(), 17)
	avail := make(map[int]int, 17)
	// 16 partial unavailable pieces totaling 64 MiB (even if cached state is stale=1!).
	for i := range 16 {
		pro.Add(PieceRequestOrderKey{InfoHash: ihHandle, Index: i}, PieceRequestOrderState{
			Priority:     types.PiecePriorityNormal,
			Partial:      true,
			Availability: 1, // stale cached positive availability after seeder disconnect
		})
		avail[i] = 0 // live availability is 0
	}
	// 1 non-partial piece with live availability > 0 sorted after the partial pieces.
	pro.Add(PieceRequestOrderKey{InfoHash: ihHandle, Index: 16}, PieceRequestOrderState{
		Priority:     types.PiecePriorityNormal,
		Partial:      false,
		Availability: 1,
	})
	avail[16] = 1
	in := fakeRequestInput{
		t:                  fakeRequestTorrent{pieceLen: pieceLen, avail: avail},
		maxUnverifiedBytes: 16 * pieceLen,
	}
	sawAvailable := false
	GetRequestablePieces(in, pro, func(_ metainfo.Hash, pieceIndex int, _ PieceRequestOrderState) bool {
		if pieceIndex == 16 {
			sawAvailable = true
		}
		return true
	})
	if !sawAvailable {
		t.Fatal("available piece 16 was starved by unavailable partial pieces consuming MaxUnverifiedBytes")
	}
}

func TestGetRequestablePiecesLiveAvailabilityEnforcesCapAfterHaveAll(t *testing.T) {
	const pieceLen = 4 << 20
	ihHandle := unique.Make(metainfo.Hash{2})
	pro := NewPieceOrder(NewTidwallBtree(), 10)
	avail := make(map[int]int, 10)
	// Cached availability is 0 (added before full seed sent HaveAll), live availability is 1.
	for i := range 10 {
		pro.Add(PieceRequestOrderKey{InfoHash: ihHandle, Index: i}, PieceRequestOrderState{
			Priority:     types.PiecePriorityNormal,
			Availability: 0,
		})
		avail[i] = 1
	}
	in := fakeRequestInput{
		t:                  fakeRequestTorrent{pieceLen: pieceLen, avail: avail},
		maxUnverifiedBytes: 3 * pieceLen,
	}
	var got []int
	GetRequestablePieces(in, pro, func(_ metainfo.Hash, pieceIndex int, _ PieceRequestOrderState) bool {
		got = append(got, pieceIndex)
		return true
	})
	if len(got) != 3 {
		t.Fatalf("expected MaxUnverifiedBytes cap of 3 pieces, got %d (%v)", len(got), got)
	}
}
