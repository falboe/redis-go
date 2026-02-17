package store

import (
	"regexp"
	"strings"
)

func globToRegex(pattern string) (*regexp.Regexp, error) {
	var result strings.Builder
	result.WriteString("^")

	for _, char := range pattern {
		switch char {
		case '*':
			result.WriteString(".*")
		case '?':
			result.WriteString(".")
		default:
			result.WriteString(regexp.QuoteMeta(string(char)))
		}
	}

	result.WriteString("$")
	return regexp.Compile(result.String())
}
