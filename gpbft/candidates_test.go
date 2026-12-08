package gpbft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAddCandidatePrefixes(t *testing.T) {
	t.Parallel()

	ptCid := MakeCid([]byte("pt"))
	chain, err := NewChain(
		&TipSet{Epoch: 0, Key: []byte("base"), PowerTable: ptCid},
		&TipSet{Epoch: 1, Key: []byte("t1"), PowerTable: ptCid},
		&TipSet{Epoch: 2, Key: []byte("t2"), PowerTable: ptCid},
		&TipSet{Epoch: 3, Key: []byte("t3"), PowerTable: ptCid},
		&TipSet{Epoch: 4, Key: []byte("t4"), PowerTable: ptCid},
	)
	require.NoError(t, err)

	inst := &instance{
		candidates: map[ECChainKey]struct{}{
			chain.BaseChain().Key(): {},
		},
	}

	// First call must insert every non-base prefix from Prefix(1) through Prefix(Len-1).
	require.True(t, inst.addCandidatePrefixes(chain))
	for l := 0; l < chain.Len(); l++ {
		require.True(t, inst.isCandidate(chain.Prefix(l)), "expected prefix of length %d to be a candidate", l+1)
	}

	// Repeating the call on the same chain must be a no-op and return false.
	require.False(t, inst.addCandidatePrefixes(chain))

	// Extending the chain must insert all newly added longer prefixes and stop at the already-cached prefix.
	extended := chain.Extend([]byte("t5"))
	extended = extended.Extend([]byte("t6"))
	require.True(t, inst.addCandidatePrefixes(extended))
	for l := 0; l < extended.Len(); l++ {
		require.True(t, inst.isCandidate(extended.Prefix(l)), "expected extended prefix of length %d to be a candidate", l+1)
	}
	require.False(t, inst.addCandidatePrefixes(extended))
}
