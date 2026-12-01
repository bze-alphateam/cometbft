package core_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	dbm "github.com/cometbft/cometbft-db"

	abci "github.com/cometbft/cometbft/abci/types"
	cfg "github.com/cometbft/cometbft/config"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/libs/pubsub/query"
	"github.com/cometbft/cometbft/rpc/core"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/state/txindex"
	"github.com/cometbft/cometbft/state/txindex/kv"
	"github.com/cometbft/cometbft/types"
)

// oldPath hides SearchRefs, so TxSearch takes the original load-everything path.
type oldPath struct{ txindex.TxIndexer }

func newEnv(idx txindex.TxIndexer, timeout time.Duration) *core.Environment {
	c := cfg.DefaultRPCConfig()
	c.TimeoutSearch = timeout
	return &core.Environment{TxIndexer: idx, Config: *c}
}

func ptr(i int) *int { return &i }

// indexFixture indexes 250 txs over heights 1..50 (five per block); tx i is
// sent by addr(i%3). Indexing order is shuffled so the store order differs
// from the result order.
func indexFixture(t *testing.T) *kv.TxIndex {
	t.Helper()
	idx := kv.NewTxIndex(dbm.NewMemDB())
	for n := 0; n < 250; n++ {
		i := (n * 7) % 250
		r := &abci.TxResult{
			Height: int64(1 + i/5),
			Index:  uint32(i % 5),
			Tx:     types.Tx(fmt.Sprintf("tx-%d", i)),
			Result: abci.ExecTxResult{Code: abci.CodeTypeOK, Events: []abci.Event{
				{Type: "transfer", Attributes: []abci.EventAttribute{
					{Key: "sender", Value: fmt.Sprintf("addr%d", i%3), Index: true},
				}},
				{Type: "transfer", Attributes: []abci.EventAttribute{
					{Key: "sender", Value: fmt.Sprintf("addr%d", i%3), Index: true},
				}},
			}},
		}
		require.NoError(t, idx.Index(r))
	}
	return idx
}

func render(t *testing.T, v interface{}, err error) string {
	t.Helper()
	if err != nil {
		return "error: " + err.Error()
	}
	bz, mErr := cmtjson.Marshal(v)
	require.NoError(t, mErr)
	return string(bz)
}

func TestTxSearchByRefsEqualsOldPath(t *testing.T) {
	idx := indexFixture(t)
	newEnvironment := newEnv(idx, 0)
	oldEnvironment := newEnv(oldPath{idx}, 0)
	ctx := &rpctypes.Context{}

	queries := []string{
		"transfer.sender = 'addr0'",
		"transfer.sender = 'addr1' AND tx.height >= 10 AND tx.height < 30",
		"tx.height = 7",
		"tx.height > 45",
		"transfer.sender EXISTS",
		"transfer.sender = 'nobody'",
		fmt.Sprintf("tx.hash = '%X'", types.Tx("tx-42").Hash()),
	}
	pages := []*int{nil, ptr(-1), ptr(0), ptr(1), ptr(2), ptr(3), ptr(9), ptr(100)}
	perPages := []*int{nil, ptr(0), ptr(1), ptr(7), ptr(30), ptr(100), ptr(1000)}
	orders := []string{"", "asc", "desc", "bogus"}

	n := 0
	for _, q := range queries {
		for _, page := range pages {
			for _, perPage := range perPages {
				for _, order := range orders {
					want, wantErr := oldEnvironment.TxSearch(ctx, q, false, page, perPage, order)
					got, gotErr := newEnvironment.TxSearch(ctx, q, false, page, perPage, order)
					require.Equal(t, render(t, want, wantErr), render(t, got, gotErr),
						"query %q page %v per_page %v order %q", q, page, perPage, order)
					n++
				}
			}
		}
	}
	t.Logf("compared %d requests", n)
}

func TestTxSearchByRefsOrderAndPages(t *testing.T) {
	env := newEnv(indexFixture(t), 0)
	ctx := &rpctypes.Context{}
	q := "transfer.sender = 'addr2'" // i%3 == 2: 83 txs

	var asc, desc []int64
	for page := 1; page <= 3; page++ {
		res, err := env.TxSearch(ctx, q, false, ptr(page), ptr(30), "asc")
		require.NoError(t, err)
		require.Equal(t, 83, res.TotalCount)
		for _, tx := range res.Txs {
			asc = append(asc, tx.Height*10+int64(tx.Index))
		}
		res, err = env.TxSearch(ctx, q, false, ptr(page), ptr(30), "desc")
		require.NoError(t, err)
		for _, tx := range res.Txs {
			desc = append(desc, tx.Height*10+int64(tx.Index))
		}
	}
	require.Len(t, asc, 83)
	for i := 1; i < len(asc); i++ {
		require.Less(t, asc[i-1], asc[i])
		require.Greater(t, desc[i-1], desc[i])
	}
	for i := range asc {
		require.Equal(t, asc[i], desc[len(desc)-1-i])
	}

	_, err := env.TxSearch(ctx, q, false, ptr(4), ptr(30), "asc")
	require.EqualError(t, err, "page should be within [1, 3] range, given 4")
}

// blockingRefs blocks until the search context is done, as a long key walk would.
type blockingRefs struct{ txindex.TxIndexer }

func (blockingRefs) SearchRefs(ctx context.Context, _ *query.Query) ([]txindex.TxRef, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// partialSearch stops on a done context and returns a silently truncated
// result, as the kv indexers' Search does.
type partialSearch struct{ txindex.TxIndexer }

func (partialSearch) Search(ctx context.Context, _ *query.Query) ([]*abci.TxResult, error) {
	<-ctx.Done()
	return []*abci.TxResult{}, nil
}

type partialBlocks struct{}

func (partialBlocks) Has(int64) (bool, error)                   { return false, nil }
func (partialBlocks) Index(types.EventDataNewBlockEvents) error { return nil }
func (partialBlocks) SetLogger(log.Logger)                      {}
func (partialBlocks) Search(ctx context.Context, _ *query.Query) ([]int64, error) {
	<-ctx.Done()
	return []int64{}, nil
}

func TestSearchTimeoutIsAnError(t *testing.T) {
	ctx := &rpctypes.Context{}
	idx := kv.NewTxIndex(dbm.NewMemDB())
	const timeout = 20 * time.Millisecond
	want := "search timed out after 20ms (rpc.timeout_search): context deadline exceeded"

	_, err := newEnv(blockingRefs{idx}, timeout).TxSearch(ctx, "a.b = 'c'", false, nil, nil, "")
	require.EqualError(t, err, "tx "+want)

	_, err = newEnv(partialSearch{idx}, timeout).TxSearch(ctx, "a.b = 'c'", false, nil, nil, "")
	require.EqualError(t, err, "tx "+want)

	env := newEnv(idx, timeout)
	env.BlockIndexer = partialBlocks{}
	_, err = env.BlockSearch(ctx, "a.b = 'c'", nil, nil, "")
	require.EqualError(t, err, "block "+want)
}

func TestSearchCanceledRequestIsAnError(t *testing.T) {
	reqCtx, cancel := context.WithCancel(context.Background())
	cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://localhost/tx_search", nil)
	require.NoError(t, err)
	ctx := &rpctypes.Context{HTTPReq: req}

	_, err = newEnv(indexFixture(t), 0).TxSearch(ctx, "transfer.sender = 'addr0'", false, nil, nil, "")
	require.EqualError(t, err, "tx search aborted: context canceled")
}
