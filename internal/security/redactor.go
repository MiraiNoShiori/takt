package security

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

const RedactedPlaceholder = "[REDACTED]"

var (
	secretNameRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
	secretRefRegex  = regexp.MustCompile(`\$\{\{\s*secrets\.([A-Za-z_][A-Za-z0-9_]{0,63})\s*\}\}`)
)

// ValidateSecretName checks that a secret name is safe for placeholder references and env injection.
func ValidateSecretName(name string) error {
	if !secretNameRegex.MatchString(name) {
		return fmt.Errorf("invalid secret name %q: must match ^[A-Za-z_][A-Za-z0-9_]{0,63}$", name)
	}
	return nil
}

// ExtractSecretRefs returns the sorted unique secret names referenced as ${{secrets.NAME}}.
func ExtractSecretRefs(inputs ...string) []string {
	seen := make(map[string]struct{})
	for _, s := range inputs {
		for _, m := range secretRefRegex.FindAllStringSubmatch(s, -1) {
			if len(m) == 2 {
				seen[m[1]] = struct{}{}
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// ExpandSecretRefs replaces ${{secrets.NAME}} placeholders using the provided map.
// Returns an error if any referenced secret is missing.
func ExpandSecretRefs(input string, values map[string]string) (string, error) {
	if input == "" || !strings.Contains(input, "${{") {
		return input, nil
	}
	var missing []string
	expanded := secretRefRegex.ReplaceAllStringFunc(input, func(match string) string {
		sub := secretRefRegex.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		name := sub[1]
		val, ok := values[name]
		if !ok {
			missing = append(missing, name)
			return match
		}
		return val
	})
	if len(missing) > 0 {
		sort.Strings(missing)
		return "", fmt.Errorf("missing referenced secret(s): %s", strings.Join(dedupeSorted(missing), ", "))
	}
	return expanded, nil
}

func dedupeSorted(in []string) []string {
	out := in[:0]
	for _, s := range in {
		if len(out) == 0 || out[len(out)-1] != s {
			out = append(out, s)
		}
	}
	return out
}

// Redactor scrubs injected secret values from logs and error messages.
// It is immutable after construction and safe for concurrent use.
type Redactor struct {
	replacer *strings.Replacer
}

// NewRedactor builds a redactor for the provided secret values.
// Longer values are replaced first so substrings cannot leak partial prefixes/suffixes.
// Very short values (< 4 bytes) are skipped to avoid corrupting normal output.
func NewRedactor(values []string) *Redactor {
	uniq := make(map[string]struct{}, len(values))
	cleaned := make([]string, 0, len(values))
	for _, v := range values {
		if len(v) < 4 {
			continue
		}
		if _, ok := uniq[v]; ok {
			continue
		}
		uniq[v] = struct{}{}
		cleaned = append(cleaned, v)
		// Also scrub trimmed variant if the secret contained trailing newlines.
		trimmed := strings.TrimSpace(v)
		if len(trimmed) >= 4 && trimmed != v {
			if _, ok := uniq[trimmed]; !ok {
				uniq[trimmed] = struct{}{}
				cleaned = append(cleaned, trimmed)
			}
		}
	}
	if len(cleaned) == 0 {
		return &Redactor{}
	}
	sort.Slice(cleaned, func(i, j int) bool {
		if len(cleaned[i]) != len(cleaned[j]) {
			return len(cleaned[i]) > len(cleaned[j])
		}
		return cleaned[i] < cleaned[j]
	})

	pairs := make([]string, 0, len(cleaned)*2)
	for _, s := range cleaned {
		pairs = append(pairs, s, RedactedPlaceholder)
	}
	return &Redactor{replacer: strings.NewReplacer(pairs...)}
}

// Redact replaces all registered secret values in text with [REDACTED].
func (r *Redactor) Redact(text string) string {
	if r == nil || r.replacer == nil || text == "" {
		return text
	}
	return r.replacer.Replace(text)
}
