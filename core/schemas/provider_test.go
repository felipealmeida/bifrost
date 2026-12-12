package schemas

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNetworkConfig_StreamFirstByteTimeoutRoundTrip verifies that
// stream_first_byte_timeout_in_seconds round-trips through the custom
// MarshalJSON/UnmarshalJSON, and that a zero value is omitted from the blob so
// the field stays unset (and the reader falls back to its 13-minute default).
func TestNetworkConfig_StreamFirstByteTimeoutRoundTrip(t *testing.T) {
	nc := NetworkConfig{
		DefaultRequestTimeoutInSeconds:  300,
		StreamFirstByteTimeoutInSeconds: 2700,
	}

	data, err := json.Marshal(nc)
	require.NoError(t, err)

	var decoded NetworkConfig
	require.NoError(t, json.Unmarshal(data, &decoded))

	assert.Equal(t, 2700, decoded.StreamFirstByteTimeoutInSeconds, "stream_first_byte_timeout_in_seconds should round-trip")
	assert.Contains(t, string(data), `"stream_first_byte_timeout_in_seconds":2700`)

	// 0 must be omitted so the field stays unset -> the reader's default applies.
	zero := NetworkConfig{DefaultRequestTimeoutInSeconds: 300}
	zeroData, err := json.Marshal(zero)
	require.NoError(t, err)
	assert.NotContains(t, string(zeroData), "stream_first_byte_timeout_in_seconds")
	assert.Equal(t, 0, zero.StreamFirstByteTimeoutInSeconds)
}

// TestNetworkConfig_ValidateFirstByteTimeout verifies a negative configured
// first-byte timeout is rejected while 0 (use the default) and positive values
// pass.
func TestNetworkConfig_ValidateFirstByteTimeout(t *testing.T) {
	t.Parallel()
	assert.Error(t, (&NetworkConfig{StreamFirstByteTimeoutInSeconds: -1}).Validate())
	assert.NoError(t, (&NetworkConfig{StreamFirstByteTimeoutInSeconds: 0}).Validate())
	assert.NoError(t, (&NetworkConfig{StreamFirstByteTimeoutInSeconds: 2700}).Validate())
}
