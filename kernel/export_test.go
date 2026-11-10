package kernel

// DropResolved empties the shared resolved-checkpoint cache (tests of cold
// readers).
func DropResolved() { resolved = fullCache{} }
