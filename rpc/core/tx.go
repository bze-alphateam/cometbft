package core

import (
	"context"
	"errors"
	"fmt"
	"sort"

	cmtmath "github.com/cometbft/cometbft/libs/math"
	cmtquery "github.com/cometbft/cometbft/libs/pubsub/query"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/state/txindex"
	"github.com/cometbft/cometbft/state/txindex/null"
	"github.com/cometbft/cometbft/types"
)

// Tx allows you to query the transaction results. `nil` could mean the
// transaction is in the mempool, invalidated, or was not sent in the first
// place.
// More: https://docs.cometbft.com/v0.38.x/rpc/#/Info/tx
func (env *Environment) Tx(_ *rpctypes.Context, hash []byte, prove bool) (*ctypes.ResultTx, error) {
	// if index is disabled, return error
	if _, ok := env.TxIndexer.(*null.TxIndex); ok {
		return nil, fmt.Errorf("transaction indexing is disabled")
	}

	r, err := env.TxIndexer.Get(hash)
	if err != nil {
		return nil, err
	}

	if r == nil {
		return nil, fmt.Errorf("tx (%X) not found", hash)
	}

	var proof types.TxProof
	if prove {
		block := env.BlockStore.LoadBlock(r.Height)
		if block != nil {
			proof = block.Txs.Proof(int(r.Index))
		}
	}

	return &ctypes.ResultTx{
		Hash:     hash,
		Height:   r.Height,
		Index:    r.Index,
		TxResult: r.Result,
		Tx:       r.Tx,
		Proof:    proof,
	}, nil
}

// TxSearch allows you to query for multiple transactions results. It returns a
// list of transactions (maximum ?per_page entries) and the total count.
// More: https://docs.cometbft.com/v0.38.x/rpc/#/Info/tx_search
func (env *Environment) TxSearch(
	ctx *rpctypes.Context,
	query string,
	prove bool,
	pagePtr, perPagePtr *int,
	orderBy string,
) (*ctypes.ResultTxSearch, error) {
	// if index is disabled, return error
	if _, ok := env.TxIndexer.(*null.TxIndex); ok {
		return nil, errors.New("transaction indexing is disabled")
	} else if len(query) > maxQueryLength {
		return nil, errors.New("maximum query length exceeded")
	}

	q, err := cmtquery.New(query)
	if err != nil {
		return nil, err
	}

	searchCtx, cancel := env.searchContext(ctx.Context())
	defer cancel()

	if rs, ok := env.TxIndexer.(txindex.RefSearcher); ok {
		return env.txSearchByRefs(searchCtx, rs, q, prove, pagePtr, perPagePtr, orderBy)
	}

	results, err := env.TxIndexer.Search(searchCtx, q)
	if err != nil {
		return nil, err
	}
	if err := env.searchAborted(searchCtx, "tx"); err != nil {
		return nil, err
	}

	// sort results (must be done before pagination)
	switch orderBy {
	case "desc":
		sort.Slice(results, func(i, j int) bool {
			if results[i].Height == results[j].Height {
				return results[i].Index > results[j].Index
			}
			return results[i].Height > results[j].Height
		})
	case "asc", "":
		sort.Slice(results, func(i, j int) bool {
			if results[i].Height == results[j].Height {
				return results[i].Index < results[j].Index
			}
			return results[i].Height < results[j].Height
		})
	default:
		return nil, errors.New("expected order_by to be either `asc` or `desc` or empty")
	}

	// paginate results
	totalCount := len(results)
	perPage := env.validatePerPage(perPagePtr)

	page, err := validatePage(pagePtr, perPage, totalCount)
	if err != nil {
		return nil, err
	}

	skipCount := validateSkipCount(page, perPage)
	pageSize := cmtmath.MinInt(perPage, totalCount-skipCount)

	apiResults := make([]*ctypes.ResultTx, 0, pageSize)
	for i := skipCount; i < skipCount+pageSize; i++ {
		r := results[i]

		var proof types.TxProof
		if prove {
			block := env.BlockStore.LoadBlock(r.Height)
			if block != nil {
				proof = block.Txs.Proof(int(r.Index))
			}
		}

		apiResults = append(apiResults, &ctypes.ResultTx{
			Hash:     types.Tx(r.Tx).Hash(),
			Height:   r.Height,
			Index:    r.Index,
			TxResult: r.Result,
			Tx:       r.Tx,
			Proof:    proof,
		})
	}

	return &ctypes.ResultTxSearch{Txs: apiResults, TotalCount: totalCount}, nil
}

// txSearchByRefs is TxSearch for indexers that implement txindex.RefSearcher.
// It sorts and paginates the references and loads only the page's results, so
// memory no longer grows with the TxResults of every match. Ordering,
// validation and error messages are the same as in TxSearch.
func (env *Environment) txSearchByRefs(
	ctx context.Context,
	rs txindex.RefSearcher,
	q *cmtquery.Query,
	prove bool,
	pagePtr, perPagePtr *int,
	orderBy string,
) (*ctypes.ResultTxSearch, error) {
	refs, err := rs.SearchRefs(ctx, q)
	if err != nil {
		if abortErr := env.searchAborted(ctx, "tx"); abortErr != nil {
			return nil, abortErr
		}
		return nil, err
	}

	// sort results (must be done before pagination)
	switch orderBy {
	case "desc":
		sort.Slice(refs, func(i, j int) bool {
			if refs[i].Height == refs[j].Height {
				return refs[i].Index > refs[j].Index
			}
			return refs[i].Height > refs[j].Height
		})
	case "asc", "":
		sort.Slice(refs, func(i, j int) bool {
			if refs[i].Height == refs[j].Height {
				return refs[i].Index < refs[j].Index
			}
			return refs[i].Height < refs[j].Height
		})
	default:
		return nil, errors.New("expected order_by to be either `asc` or `desc` or empty")
	}

	// paginate results
	totalCount := len(refs)
	perPage := env.validatePerPage(perPagePtr)

	page, err := validatePage(pagePtr, perPage, totalCount)
	if err != nil {
		return nil, err
	}

	skipCount := validateSkipCount(page, perPage)
	pageSize := cmtmath.MinInt(perPage, totalCount-skipCount)

	apiResults := make([]*ctypes.ResultTx, 0, pageSize)
	for i := skipCount; i < skipCount+pageSize; i++ {
		r, err := env.TxIndexer.Get(refs[i].Hash)
		if err != nil {
			return nil, fmt.Errorf("failed to get Tx{%X}: %w", refs[i].Hash, err)
		}
		if r == nil {
			return nil, fmt.Errorf("failed to get Tx{%X}: not found", refs[i].Hash)
		}

		var proof types.TxProof
		if prove {
			block := env.BlockStore.LoadBlock(r.Height)
			if block != nil {
				proof = block.Txs.Proof(int(r.Index))
			}
		}

		apiResults = append(apiResults, &ctypes.ResultTx{
			Hash:     types.Tx(r.Tx).Hash(),
			Height:   r.Height,
			Index:    r.Index,
			TxResult: r.Result,
			Tx:       r.Tx,
			Proof:    proof,
		})
	}

	return &ctypes.ResultTxSearch{Txs: apiResults, TotalCount: totalCount}, nil
}

// searchContext bounds an index search with rpc.timeout_search when it is set.
func (env *Environment) searchContext(parent context.Context) (context.Context, context.CancelFunc) {
	if env.Config.TimeoutSearch > 0 {
		return context.WithTimeout(parent, env.Config.TimeoutSearch)
	}
	return context.WithCancel(parent)
}

// searchAborted reports a search that stopped before it finished. The kv
// indexers stop early on a done context and return what they have so far;
// that partial result must never reach the caller as if it were complete.
func (env *Environment) searchAborted(ctx context.Context, kind string) error {
	err := ctx.Err()
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.DeadlineExceeded) && env.Config.TimeoutSearch > 0:
		return fmt.Errorf("%s search timed out after %s (rpc.timeout_search): %w", kind, env.Config.TimeoutSearch, err)
	default:
		return fmt.Errorf("%s search aborted: %w", kind, err)
	}
}
