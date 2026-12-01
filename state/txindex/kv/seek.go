package kv

import (
	"context"
	"math"
	"math/big"
	"strconv"

	"github.com/cometbft/cometbft/state/indexer"
)

// Height seek.
//
// Index keys are "<prefix><height>/<index>[$es$<seq>]" with the height in
// decimal text, so a height-bounded walk used to iterate every key under the
// prefix. Within one digit length, text order equals numeric order, and "/"
// sorts before "0", so the keys of heights [lo, hi] with L digits all lie in
// [prefix+lo, prefix+hi+"0"). seekRanges returns one such range per digit
// length. Keys of shorter heights that sort inside a range (height x sits just
// before 10x..10x+9) are still visited and dropped by the existing height
// checks, so the ranges only narrow the walk to a superset of what passes.

// seekMargin is how far past the highest indexed height a walk with no upper
// bound looks. The walk re-checks the highest height afterwards and scans any
// blocks indexed past this point, so the margin only saves re-scans.
const seekMargin = 10_000

type keyRange struct{ start, end []byte }

// SetMaxIndexedHeight raises the highest height the index may hold. The node
// seeds it with the block store height at startup (the index never runs ahead
// of the block store); indexing raises it further. Until it is set, height
// ranges with no upper bound scan the whole prefix as before.
func (txi *TxIndex) SetMaxIndexedHeight(h int64) {
	for {
		cur := txi.maxIndexed.Load()
		if h <= cur || txi.maxIndexed.CompareAndSwap(cur, h) {
			return
		}
	}
}

// seekBounds returns the integer height window [lo, hi] covering every height
// that can pass the range, and capped=true when hi came from the highest
// indexed height rather than from the query. ok=false means the range can't
// be used for seeking (no range, non-numeric bound, or no upper bound and no
// known highest height).
func (txi *TxIndex) seekBounds(hr indexer.QueryRange) (lo, hi int64, capped, ok bool) {
	if hr.Key == "" {
		return 0, 0, false, false
	}
	lo, hi = 0, math.MaxInt64
	maxF := big.NewFloat(math.MaxInt64 / 2)
	if hr.LowerBound != nil {
		f, isNum := hr.LowerBound.(*big.Float)
		if !isNum || f == nil {
			return 0, 0, false, false
		}
		if f.Cmp(maxF) >= 0 {
			return 1, 0, false, true // no indexed height can pass
		}
		if f.Sign() > 0 {
			lo, _ = f.Int64() // truncation = floor for positive values
		}
	}
	if hr.UpperBound != nil {
		f, isNum := hr.UpperBound.(*big.Float)
		if !isNum || f == nil {
			return 0, 0, false, false
		}
		if f.Sign() < 0 {
			return 1, 0, false, true // nothing can pass
		}
		if f.Cmp(maxF) < 0 {
			v, acc := f.Int64()
			if acc == big.Below { // not an integer: round up
				v++
			}
			hi = v
		}
	}
	if maxH := txi.maxIndexed.Load(); maxH > 0 && maxH < math.MaxInt64/4 && hi > maxH+seekMargin {
		hi, capped = maxH+seekMargin, true
	}
	if hi >= 1_000_000_000_000_000_000 {
		return 0, 0, false, false // no usable upper bound (or 19-digit heights): scan it all
	}
	return lo, hi, capped, true
}

// seekRanges returns the store ranges under prefix (which ends in "/") holding
// every key whose height text right after the prefix lies in [lo, hi].
func seekRanges(prefix []byte, lo, hi int64) []keyRange {
	var out []keyRange
	if lo < 0 {
		lo = 0
	}
	bucketLo, bucketHi := int64(0), int64(9) // heights with 1 digit, then 2, ...
	for lo <= hi {
		if bucketHi >= lo {
			from, to := max(lo, bucketLo), min(hi, bucketHi)
			if from > to {
				break
			}
			out = append(out, keyRange{
				start: append(append([]byte{}, prefix...), strconv.FormatInt(from, 10)...),
				end:   append(append(append([]byte{}, prefix...), strconv.FormatInt(to, 10)...), '0'),
			})
			lo = to + 1
		}
		if bucketHi > math.MaxInt64/10 {
			break
		}
		bucketLo, bucketHi = bucketHi+1, bucketHi*10+9
	}
	return out
}

// sideRanges are the parts of the prefix whose first byte is not a digit.
// They hold keys of other values that merely start with "<value>/" (e.g.
// "ibc/..." under "denom/ibc/"), which the full prefix walk also visited.
func sideRanges(prefix []byte) []keyRange {
	lowEnd := append(append([]byte{}, prefix...), '0')
	highStart := append(append([]byte{}, prefix...), '9'+1)
	end := append([]byte{}, prefix...)
	end[len(end)-1]++ // prefix ends in "/": its successor bounds the prefix
	return []keyRange{{start: prefix, end: lowEnd}, {start: highStart, end: end}}
}

// walkHeights calls visit for every key under prefix that can pass the height
// range hr, seeking to the height window when hr allows it and iterating the
// whole prefix otherwise. It stops when ctx is done; callers check ctx.Err().
func (txi *TxIndex) walkHeights(
	ctx context.Context,
	prefix []byte,
	hr indexer.QueryRange,
	visit func(key, value []byte),
) {
	lo, hi, capped, ok := txi.seekBounds(hr)
	if !ok {
		txi.iterate(ctx, prefix, prefixEnd(prefix), visit)
		return
	}
	for _, r := range sideRanges(prefix) {
		txi.iterate(ctx, r.start, r.end, visit)
	}
	for {
		for _, r := range seekRanges(prefix, lo, hi) {
			txi.iterate(ctx, r.start, r.end, visit)
		}
		if !capped || ctx.Err() != nil {
			return
		}
		// Blocks indexed past the cap during the walk: scan them too.
		maxH := txi.maxIndexed.Load()
		if maxH+seekMargin <= hi {
			return
		}
		nlo, nhi, ncapped, nok := txi.seekBounds(hr)
		if !nok || nhi <= hi {
			return
		}
		lo, hi, capped = max(nlo, hi+1), nhi, ncapped
	}
}

func (txi *TxIndex) iterate(ctx context.Context, start, end []byte, visit func(key, value []byte)) {
	it, err := txi.store.Iterator(start, end)
	if err != nil {
		panic(err)
	}
	defer it.Close()
	for ; it.Valid(); it.Next() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		visit(it.Key(), it.Value())
	}
	if err := it.Error(); err != nil {
		panic(err)
	}
}

func prefixEnd(prefix []byte) []byte {
	end := append([]byte{}, prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xFF {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}
