package kv_test

import (
	"context"
	"fmt"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	db "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/state/txindex"
	"github.com/cometbft/cometbft/state/txindex/kv"
	"github.com/cometbft/cometbft/types"
)

type refKey struct {
	hash   string
	height int64
	index  uint32
}

func attr(k, v string) abci.EventAttribute {
	return abci.EventAttribute{Key: k, Value: v, Index: true}
}

// fixtureIndex indexes 30 txs over heights 1..10 (three per block). Even txs
// are sent by addr0, odd ones by addr1; every third tx carries a second
// transfer event from the same sender, so it matches twice per condition.
func fixtureIndex(t *testing.T) (*kv.TxIndex, []*abci.TxResult) {
	t.Helper()
	idx := kv.NewTxIndex(db.NewMemDB())
	var all []*abci.TxResult
	for i := 0; i < 30; i++ {
		sender := fmt.Sprintf("addr%d", i%2)
		events := []abci.Event{
			{Type: "message", Attributes: []abci.EventAttribute{attr("action", "send")}},
			{Type: "transfer", Attributes: []abci.EventAttribute{attr("sender", sender), attr("amount", fmt.Sprint(i))}},
		}
		if i%3 == 0 {
			events = append(events, abci.Event{Type: "transfer", Attributes: []abci.EventAttribute{attr("sender", sender), attr("amount", "1000")}})
		}
		r := &abci.TxResult{
			Height: int64(1 + i/3),
			Index:  uint32(i % 3),
			Tx:     types.Tx(fmt.Sprintf("tx-%d", i)),
			Result: abci.ExecTxResult{Code: abci.CodeTypeOK, Events: events},
		}
		require.NoError(t, idx.Index(r))
		all = append(all, r)
	}
	return idx, all
}

func refsOf(results []*abci.TxResult) []refKey {
	out := make([]refKey, 0, len(results))
	for _, r := range results {
		out = append(out, refKey{string(types.Tx(r.Tx).Hash()), r.Height, r.Index})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].hash < out[j].hash })
	return out
}

func keysOf(refs []txindex.TxRef) []refKey {
	out := make([]refKey, 0, len(refs))
	for _, r := range refs {
		out = append(out, refKey{string(r.Hash), r.Height, r.Index})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].hash < out[j].hash })
	return out
}

func TestSearchRefsMatchesSearch(t *testing.T) {
	idx, all := fixtureIndex(t)
	ctx := context.Background()

	queries := []string{
		"transfer.sender = 'addr0'",
		"transfer.sender = 'addr1' AND message.action = 'send'",
		"transfer.sender = 'addr0' AND tx.height > 3 AND tx.height <= 8",
		"tx.height = 4",
		"tx.height >= 2 AND tx.height <= 5",
		"transfer.amount > 20",
		"transfer.amount >= 5 AND transfer.amount < 10",
		"transfer.sender EXISTS",
		"transfer.sender CONTAINS 'addr'",
		"transfer.sender = 'addr0' AND transfer.amount = 1000",
		"transfer.sender = 'nobody'",
		"transfer.sender = 'addr0' AND tx.height = 99",
		fmt.Sprintf("tx.hash = '%X'", types.Tx(all[7].Tx).Hash()),
		"tx.hash = '00'",
	}
	for _, q := range queries {
		t.Run(q, func(t *testing.T) {
			want, err := idx.Search(ctx, query.MustCompile(q))
			require.NoError(t, err)
			got, err := idx.SearchRefs(ctx, query.MustCompile(q))
			require.NoError(t, err)
			require.Equal(t, refsOf(want), keysOf(got))
		})
	}
}

func TestSearchRefsOneRefPerTx(t *testing.T) {
	idx, _ := fixtureIndex(t)
	// every third addr0 tx matches through two transfer events
	got, err := idx.SearchRefs(context.Background(), query.MustCompile("transfer.sender = 'addr0'"))
	require.NoError(t, err)
	require.Len(t, got, 15)
}

func TestSearchRefsSameTxAtTwoHeights(t *testing.T) {
	idx := kv.NewTxIndex(db.NewMemDB())
	tx := types.Tx("replayed")
	ev := []abci.Event{{Type: "transfer", Attributes: []abci.EventAttribute{attr("sender", "addr0")}}}
	first := &abci.TxResult{Height: 10, Index: 1, Tx: tx, Result: abci.ExecTxResult{Code: 5, Events: ev}}
	second := &abci.TxResult{Height: 12, Index: 0, Tx: tx, Result: abci.ExecTxResult{Code: 6, Events: ev}}
	require.NoError(t, idx.Index(first))
	require.NoError(t, idx.Index(second)) // both failed: the second overwrites the stored record

	q := query.MustCompile("transfer.sender = 'addr0'")
	want, err := idx.Search(context.Background(), q)
	require.NoError(t, err)
	got, err := idx.SearchRefs(context.Background(), q)
	require.NoError(t, err)
	require.Equal(t, refsOf(want), keysOf(got))
	require.Equal(t, []txindex.TxRef{{Hash: tx.Hash(), Height: 12, Index: 0}}, got)
}

func TestSearchRefsLegacyKeys(t *testing.T) {
	store := db.NewMemDB()
	idx := kv.NewTxIndex(store)
	r := &abci.TxResult{Height: 5, Index: 2, Tx: types.Tx("legacy"), Result: abci.ExecTxResult{Code: abci.CodeTypeOK}}
	require.NoError(t, idx.Index(r))
	hash := types.Tx(r.Tx).Hash()
	// key written before event sequences existed: no "$es$" suffix, and a
	// value containing the separator
	require.NoError(t, store.Set([]byte("sender/addr/with/slash/5/2"), hash))

	q := query.MustCompile("sender = 'addr/with/slash'")
	want, err := idx.Search(context.Background(), q)
	require.NoError(t, err)
	got, err := idx.SearchRefs(context.Background(), q)
	require.NoError(t, err)
	require.Equal(t, refsOf(want), keysOf(got))
	require.Equal(t, []txindex.TxRef{{Hash: hash, Height: 5, Index: 2}}, got)
}

func TestSearchRefsCanceledContextIsAnError(t *testing.T) {
	idx, _ := fixtureIndex(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, q := range []string{"transfer.sender = 'addr0'", "tx.hash = '00'"} {
		got, err := idx.SearchRefs(ctx, query.MustCompile(q))
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, got)
	}
}
