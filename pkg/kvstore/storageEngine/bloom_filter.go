package storageengine

import "hash/fnv"

// Ten bits per key and seven hashes let about 1% of absent keys through.
const (
	bloomBitsPerKey = 10
	bloomHashes     = 7
)

// bloomFilter tells, without a disk read, that an SSTable does not hold a key. It
// can be wrong in one direction only: an absent key may look present.
type bloomFilter struct {
	bitstring []byte
}

// newBloomFilter builds a filter from the bloomHash of every key in an SSTable,
// deleted keys included. Their tombstones have to be found too.
func newBloomFilter(hashes []uint64) *bloomFilter {
	bf := &bloomFilter{bitstring: make([]byte, (bloomBitsPerKey*len(hashes)+7)/8)}
	for _, h := range hashes {
		for i := range uint64(bloomHashes) {
			bit := bf.bit(h, i)
			bf.bitstring[bit/8] |= 1 << (bit % 8)
		}
	}
	return bf
}

// keyNotPresent reports whether the key is definitely absent.
func (bf *bloomFilter) keyNotPresent(key string) bool {
	if len(bf.bitstring) == 0 {
		return false // no filter: the key may be present
	}
	h := bloomHash(key)
	for i := range uint64(bloomHashes) {
		bit := bf.bit(h, i)
		if bf.bitstring[bit/8]&(1<<(bit%8)) == 0 {
			return true
		}
	}
	return false
}

// bit returns the position of a key's i-th bit. The positions come from two
// hashes, which works as well as computing bloomHashes separate ones.
func (bf *bloomFilter) bit(h, i uint64) uint64 {
	step := mix(h) | 1
	return (h + i*step) % uint64(8*len(bf.bitstring))
}

// bloomHash hashes a key for newBloomFilter.
func bloomHash(key string) uint64 {
	f := fnv.New64a()
	f.Write([]byte(key))
	return mix(f.Sum64())
}

// mix spreads every input bit over the whole result (the splitmix64 finalizer).
// FNV alone leaves similar keys with similar hashes.
func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}
