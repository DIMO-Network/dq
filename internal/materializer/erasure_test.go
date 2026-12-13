package materializer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestErasureSet_NilFromErasesAll(t *testing.T) {
	s := erasureSet{"did:a": nil}
	assert.True(t, s.rawErased("did:a", time.Unix(0, 0)))
	assert.True(t, s.rawErased("did:a", time.Now()))
	assert.True(t, s.decodedErased("did:a", time.Unix(0, 0)))
	assert.False(t, s.rawErased("did:b", time.Now()))
}

func TestErasureSet_FromBound(t *testing.T) {
	from := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	s := erasureSet{"did:a": &from}
	assert.False(t, s.rawErased("did:a", from.Add(-time.Nanosecond)))
	assert.True(t, s.rawErased("did:a", from))
	assert.True(t, s.rawErased("did:a", from.Add(time.Hour)))
	assert.False(t, s.decodedErased("did:a", from.Add(-time.Hour)))
	assert.True(t, s.decodedErased("did:a", from))
	assert.False(t, s.rawErased("did:other", from.Add(time.Hour)))
	assert.False(t, erasureSet(nil).rawErased("did:a", from))
}
