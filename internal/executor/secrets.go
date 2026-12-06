package executor

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/MiraiNoShiori/takt/internal/model"
	"github.com/MiraiNoShiori/takt/internal/security"
)

// SecretLookup resolves a batch of secret names into decrypted plaintext values.
type SecretLookup func(names []string) (map[string]string, error)

// ExtractJobSecretRefs scans a job's spec for ${{secrets.NAME}} placeholders.
func ExtractJobSecretRefs(job model.Job) ([]string, error) {
	switch job.Kind {
	case model.JobKindHTTPProbe:
		spec, err := job.DecodeHTTPProbeSpec()
		if err != nil {
			return nil, err
		}
		inputs := []string{spec.URL, spec.Body}
		for _, v := range spec.Headers {
			inputs = append(inputs, v)
		}
		return security.ExtractSecretRefs(inputs...), nil
	case model.JobKindShell:
		spec, err := job.DecodeShellSpec()
		if err != nil {
			return nil, err
		}
		inputs := []string{spec.Command, spec.WorkDir}
		for _, v := range spec.Env {
			inputs = append(inputs, v)
		}
		return security.ExtractSecretRefs(inputs...), nil
	default:
		return nil, nil
	}
}

// ResolveJobSecrets returns an in-memory copy of job with ${{secrets.NAME}} expanded,
// plus the plaintext values that were injected (so the caller can redact logs/errors).
func ResolveJobSecrets(job model.Job, lookup SecretLookup) (model.Job, []string, error) {
	refs, err := ExtractJobSecretRefs(job)
	if err != nil || len(refs) == 0 {
		return job, nil, err
	}
	if lookup == nil {
		return model.Job{}, nil, fmt.Errorf("job references secrets (%s) but secret store is not configured", strings.Join(refs, ", "))
	}

	values, err := lookup(refs)
	if err != nil {
		return model.Job{}, nil, err
	}

	secretVals := make([]string, 0, len(refs))
	for _, name := range refs {
		val, ok := values[name]
		if !ok {
			return model.Job{}, nil, fmt.Errorf("missing referenced secret %q", name)
		}
		secretVals = append(secretVals, val)
	}

	resolved := job
	switch job.Kind {
	case model.JobKindHTTPProbe:
		spec, err := job.DecodeHTTPProbeSpec()
		if err != nil {
			return model.Job{}, nil, err
		}
		if spec.URL, err = security.ExpandSecretRefs(spec.URL, values); err != nil {
			return model.Job{}, nil, err
		}
		if spec.Body, err = security.ExpandSecretRefs(spec.Body, values); err != nil {
			return model.Job{}, nil, err
		}
		if len(spec.Headers) > 0 {
			newHeaders := make(map[string]string, len(spec.Headers))
			for k, v := range spec.Headers {
				expanded, err := security.ExpandSecretRefs(v, values)
				if err != nil {
					return model.Job{}, nil, err
				}
				newHeaders[k] = expanded
			}
			spec.Headers = newHeaders
		}
		raw, err := json.Marshal(spec)
		if err != nil {
			return model.Job{}, nil, err
		}
		resolved.Spec = raw
	case model.JobKindShell:
		spec, err := job.DecodeShellSpec()
		if err != nil {
			return model.Job{}, nil, err
		}
		if spec.Command, err = security.ExpandSecretRefs(spec.Command, values); err != nil {
			return model.Job{}, nil, err
		}
		if spec.WorkDir, err = security.ExpandSecretRefs(spec.WorkDir, values); err != nil {
			return model.Job{}, nil, err
		}
		if len(spec.Env) > 0 {
			newEnv := make(map[string]string, len(spec.Env))
			for k, v := range spec.Env {
				expanded, err := security.ExpandSecretRefs(v, values)
				if err != nil {
					return model.Job{}, nil, err
				}
				newEnv[k] = expanded
			}
			spec.Env = newEnv
		}
		raw, err := json.Marshal(spec)
		if err != nil {
			return model.Job{}, nil, err
		}
		resolved.Spec = raw
	}

	return resolved, secretVals, nil
}
