package connector

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/id"
)

func TestMutedRooms(t *testing.T) {
	var rules pushRules
	require.NoError(t, json.Unmarshal([]byte(`{"global": {
		"override": [
			{"rule_id": "!element:x", "enabled": true, "actions": [], "conditions": [{"kind": "event_match", "key": "room_id", "pattern": "!element:x"}]},
			{"rule_id": "org.interferolog.archived.!archived:x", "enabled": true, "actions": [], "conditions": [{"kind": "event_property_is", "key": "room_id", "value": "!archived:x"}]}
		],
		"room": [
			{"rule_id": "!bridge:x", "enabled": true, "actions": []},
			{"rule_id": "!loud:x", "enabled": true, "actions": ["notify"]},
			{"rule_id": "!off:x", "enabled": false, "actions": []}
		]
	}}`), &rules))
	assert.Equal(t, map[id.RoomID]bool{"!element:x": true, "!bridge:x": true}, rules.mutedRooms())
}
