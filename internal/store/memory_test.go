package store_test

import (
	"testing"

	"github.com/kushalk47/go-taskqueue/internal/store"
	"github.com/kushalk47/go-taskqueue/internal/store/storetest"
)

func TestMemoryConformance(t *testing.T) {
	storetest.Run(t, func(*testing.T) store.Store { return store.NewMemory() })
}
