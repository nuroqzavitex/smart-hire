package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nuroqzavitex/smarthire/services/application/internal/config"
)

func TestLoad_SagaWorkers(t *testing.T) {
	t.Setenv("APPLICATION_DB_DSN", "postgres://x")
	c, err := config.Load()
	require.NoError(t, err)
	assert.Equal(t, 4, c.SagaWorkers)

	t.Setenv("APPLICATION_SAGA_WORKERS", "0")
	_, err = config.Load()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "APPLICATION_SAGA_WORKERS")
}
