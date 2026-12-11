package credentials

// FromHeaders selects the first valid credential from normalized header names.
// read transfers ownership of a temporary buffer, which is cleared after use.
// It must return joined header values so duplicate fields are rejected by token
// validation, rather than silently selecting their first value.
// Returned bytes belong to the caller and should be cleared after use.
func FromHeaders(names []string, read func(string) ([]byte, error)) []byte {
	for _, name := range names {
		value, err := read(name)
		if err == nil {
			token := value
			if name == "authorization" {
				token = Bearer(value)
			}
			if ValidToken(token) {
				result := append([]byte(nil), token...)
				clear(value)
				return result
			}
		}
		clear(value)
	}
	return nil
}
