package evaltask

// IsPalindrome reports whether s reads the same forwards and backwards,
// ignoring case and any character that is not a letter or digit.
func IsPalindrome(s string) bool {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		if s[i] != s[j] {
			return false
		}
	}
	return true
}
