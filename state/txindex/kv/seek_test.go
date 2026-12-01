package kv_test

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	db "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/state/txindex/kv"
	"github.com/cometbft/cometbft/types"
)

// boundaryHeights straddle every digit-length change the seek has to handle.
var boundaryHeights = []int64{
	1, 2, 8, 9, 10, 11, 12, 19, 20, 21,
	95, 98, 99, 100, 101, 102, 110, 200,
	999, 1000, 1001, 9999, 10000, 10001,
	99999, 100000, 100001, 999990, 999998, 999999, 1000000, 1000001, 1000010,
}

type seekTx struct {
	res  *abci.TxResult
	hash string
}

// seekFixture indexes, at every boundary height, two txs: index 0 sent by
// addr0 and index 1 sent by addr1, both with a message.action event.
func seekFixture(t *testing.T) (*kv.TxIndex, db.DB, []seekTx) {
	t.Helper()
	store := db.NewMemDB()
	idx := kv.NewTxIndex(store)
	var txs []seekTx
	for _, h := range boundaryHeights {
		for i := uint32(0); i < 2; i++ {
			r := &abci.TxResult{
				Height: h,
				Index:  i,
				Tx:     types.Tx(fmt.Sprintf("tx-%d-%d", h, i)),
				Result: abci.ExecTxResult{Code: abci.CodeTypeOK, Events: []abci.Event{
					{Type: "transfer", Attributes: []abci.EventAttribute{
						attr("sender", fmt.Sprintf("addr%d", i)),
						attr("amount", fmt.Sprint(h%7)),
					}},
					{Type: "message", Attributes: []abci.EventAttribute{attr("action", "send")}},
				}},
			}
			require.NoError(t, idx.Index(r))
			txs = append(txs, seekTx{res: r, hash: string(types.Tx(r.Tx).Hash())})
		}
	}
	return idx, store, txs
}

// heightFiltered is the full-scan answer: the same query without its height
// conditions (which walks the whole prefix), filtered by height afterwards.
func heightFiltered(t *testing.T, idx *kv.TxIndex, q string, in func(int64) bool) []refKey {
	t.Helper()
	all, err := idx.Search(context.Background(), query.MustCompile(q))
	require.NoError(t, err)
	var kept []*abci.TxResult
	for _, r := range all {
		if in(r.Height) {
			kept = append(kept, r)
		}
	}
	return refsOf(kept)
}

func seekAnswer(t *testing.T, idx *kv.TxIndex, q string) []refKey {
	t.Helper()
	got, err := idx.SearchRefs(context.Background(), query.MustCompile(q))
	require.NoError(t, err)
	res, err := idx.Search(context.Background(), query.MustCompile(q))
	require.NoError(t, err)
	require.Equal(t, refsOf(res), keysOf(got), "Search and SearchRefs disagree")
	return keysOf(got)
}

var heightWindows = []struct {
	cond string
	in   func(int64) bool
}{
	{"tx.height > 9 AND tx.height < 11", func(h int64) bool { return h > 9 && h < 11 }},
	{"tx.height >= 9 AND tx.height <= 11", func(h int64) bool { return h >= 9 && h <= 11 }},
	{"tx.height >= 99 AND tx.height <= 101", func(h int64) bool { return h >= 99 && h <= 101 }},
	{"tx.height > 99 AND tx.height <= 1000", func(h int64) bool { return h > 99 && h <= 1000 }},
	{"tx.height >= 999999 AND tx.height <= 1000000", func(h int64) bool { return h >= 999999 && h <= 1000000 }},
	{"tx.height > 999998.5 AND tx.height < 1000000.5", func(h int64) bool { return h >= 999999 && h <= 1000000 }},
	{"tx.height > 9.5 AND tx.height < 100.5", func(h int64) bool { return h >= 10 && h <= 100 }},
	{"tx.height >= 8 AND tx.height <= 1000003", func(h int64) bool { return h >= 8 && h <= 1000003 }},
	{"tx.height >= 100", func(h int64) bool { return h >= 100 }},                  // lower only
	{"tx.height > 999999", func(h int64) bool { return h > 999999 }},              // lower only
	{"tx.height <= 100", func(h int64) bool { return h <= 100 }},                  // upper only
	{"tx.height < 10", func(h int64) bool { return h < 10 }},                      // upper only
	{"tx.height >= 0 AND tx.height <= 12", func(h int64) bool { return h <= 12 }}, // includes 0
	{"tx.height > 2000000", func(int64) bool { return false }},
	{"tx.height > 50 AND tx.height < 20", func(int64) bool { return false }},
	{"tx.height < 99999999999", func(int64) bool { return true }}, // upper far past the tip
}

func TestSeekEqualsFullScan(t *testing.T) {
	idx, _, _ := seekFixture(t)
	for _, base := range []string{
		"transfer.sender = 'addr0'",
		"transfer.sender = 'addr1' AND transfer.amount = 3",     // AND, same event
		"transfer.sender = 'addr0' AND message.action = 'send'", // AND, different events
		"transfer.sender = 'addr1' AND transfer.amount > 4",     // EQ + non-height range
		"transfer.sender = 'nobody'",
	} {
		for _, w := range heightWindows {
			q := base + " AND " + w.cond
			t.Run(q, func(t *testing.T) {
				require.Equal(t, heightFiltered(t, idx, base, w.in), seekAnswer(t, idx, q))
			})
		}
	}
}

func TestSeekHeightOnlyRanges(t *testing.T) {
	idx, _, txs := seekFixture(t)
	for _, w := range heightWindows {
		t.Run(w.cond, func(t *testing.T) {
			var want []*abci.TxResult
			for _, tx := range txs {
				if w.in(tx.res.Height) {
					want = append(want, tx.res)
				}
			}
			require.Equal(t, refsOf(want), seekAnswer(t, idx, w.cond))
		})
	}
}

func TestSeekLegacyKeysAndSlashValues(t *testing.T) {
	idx, store, _ := seekFixture(t)
	put := func(key string, h int64, i uint32, txText string) string {
		r := &abci.TxResult{Height: h, Index: i, Tx: types.Tx(txText), Result: abci.ExecTxResult{Code: abci.CodeTypeOK}}
		require.NoError(t, idx.Index(r))
		hash := types.Tx(r.Tx).Hash()
		require.NoError(t, store.Set([]byte(key), hash))
		return string(hash)
	}
	legacy := put("transfer.sender/addr0/100/7", 100, 7, "legacy-100")           // no $es$
	legacyBig := put("transfer.sender/addr0/1000000/7", 1000000, 7, "legacy-1m") // no $es$
	// Other values that start with "addr0/": kept when the rest starts with
	// a non-digit, dropped (the accepted behaviour change) when it starts
	// with a digit that sorts outside the height window.
	slashAlpha := put("transfer.sender/addr0/x/y/101/3$es$9", 101, 3, "slash-alpha")
	slashDigit := put("transfer.sender/addr0/7q/101/4$es$9", 101, 4, "slash-digit")

	q := "transfer.sender = 'addr0' AND tx.height >= 99 AND tx.height <= 101"
	full := heightFiltered(t, idx, "transfer.sender = 'addr0'", func(h int64) bool { return h >= 99 && h <= 101 })
	got := seekAnswer(t, idx, q)

	has := func(set []refKey, hash string) bool {
		for _, r := range set {
			if r.hash == hash {
				return true
			}
		}
		return false
	}
	require.True(t, has(got, legacy))
	require.True(t, has(got, slashAlpha))
	require.True(t, has(full, slashDigit), "the full scan matches the V/<digit> false positive")
	require.False(t, has(got, slashDigit), "the seek drops it")

	var fullWithoutDigit []refKey
	for _, r := range full {
		if r.hash != slashDigit {
			fullWithoutDigit = append(fullWithoutDigit, r)
		}
	}
	require.Equal(t, fullWithoutDigit, got)

	got = seekAnswer(t, idx, "transfer.sender = 'addr0' AND tx.height > 999999")
	require.True(t, has(got, legacyBig))
}

// Before anything is indexed or seeded, lower-only ranges fall back to the
// full scan; once a height is known they seek. Both give the same answer.
func TestSeekLowerOnlyBeforeAndAfterSeed(t *testing.T) {
	store := db.NewMemDB()
	writer := kv.NewTxIndex(store)
	for _, h := range boundaryHeights {
		r := &abci.TxResult{Height: h, Tx: types.Tx(fmt.Sprint("tx-", h)), Result: abci.ExecTxResult{
			Code: abci.CodeTypeOK, Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{attr("sender", "addr0")}}},
		}}
		require.NoError(t, writer.Index(r))
	}
	fresh := kv.NewTxIndex(store) // a restarted node: nothing indexed yet
	q := "transfer.sender = 'addr0' AND tx.height >= 1000"
	before := seekAnswer(t, fresh, q)
	fresh.SetMaxIndexedHeight(1000010)
	require.Equal(t, before, seekAnswer(t, fresh, q))
	require.Len(t, before, 14)
}

// Lower-only searches while blocks are being indexed, including jumps far
// past the seek margin: every answer must contain every tx indexed before the
// search started and nothing that is not indexed. Run with -race.
func TestSeekLowerOnlyWithConcurrentIndexing(t *testing.T) {
	idx := kv.NewTxIndex(db.NewMemDB())
	index := func(h int64) {
		r := &abci.TxResult{Height: h, Tx: types.Tx(fmt.Sprint("tx-", h)), Result: abci.ExecTxResult{
			Code: abci.CodeTypeOK, Events: []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{attr("sender", "addr0")}}},
		}}
		if err := idx.Index(r); err != nil {
			t.Error(err) // also called from the indexing goroutine: no FailNow
		}
	}
	for h := int64(1); h <= 50; h++ {
		index(h)
	}

	var done atomic.Int64 // highest height fully indexed
	done.Store(50)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		h := int64(50)
		for i := 0; i < 400; i++ {
			if i%40 == 0 {
				h += 25_000 // far past the seek margin
			} else {
				h += 1 + int64(i%3)
			}
			index(h)
			done.Store(h)
		}
	}()

	q := query.MustCompile("transfer.sender = 'addr0' AND tx.height >= 40")
	for i := 0; i < 200; i++ {
		indexedBefore := done.Load()
		refs, err := idx.SearchRefs(context.Background(), q)
		require.NoError(t, err)
		heights := make([]int64, 0, len(refs))
		for _, r := range refs {
			heights = append(heights, r.Height)
		}
		sort.Slice(heights, func(a, b int) bool { return heights[a] < heights[b] })
		seen := map[int64]bool{}
		for _, h := range heights {
			seen[h] = true
		}
		for h := int64(40); h <= 50; h++ {
			require.True(t, seen[h])
		}
		// every height indexed before the search began must be present
		res, err := idx.Search(context.Background(), query.MustCompile("transfer.sender = 'addr0'"))
		require.NoError(t, err)
		for _, r := range res {
			if r.Height >= 40 && r.Height <= indexedBefore {
				require.True(t, seen[r.Height], "height %d indexed before the search is missing", r.Height)
			}
		}
	}
	wg.Wait()

	final := seekAnswer(t, idx, "transfer.sender = 'addr0' AND tx.height >= 40")
	require.Equal(t, heightFiltered(t, idx, "transfer.sender = 'addr0'", func(h int64) bool { return h >= 40 }), final)
}
