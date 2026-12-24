package encoding

import "encoding/json"

// decodePayloadValue reads one validated JSON value. Decoding straight into
// a map would silently replace duplicate object members before schema checks.
func decodePayloadValue(decoder *json.Decoder) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		fields := make(map[string]any)
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			name, ok := key.(string)
			if !ok {
				return nil, errIncompatible
			}
			if _, exists := fields[name]; exists {
				return nil, errIncompatible
			}
			value, err := decodePayloadValue(decoder)
			if err != nil {
				return nil, err
			}
			fields[name] = value
		}
		_, err = decoder.Token()
		return fields, err
	case json.Delim('['):
		var items []any
		for decoder.More() {
			item, err := decodePayloadValue(decoder)
			if err != nil {
				return nil, err
			}
			items = append(items, item)
		}
		_, err = decoder.Token()
		return items, err
	default:
		return token, nil
	}
}
