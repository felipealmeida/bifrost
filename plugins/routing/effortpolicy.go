package routing

// Effort policy (expertise fork): a per-rung reasoning effort, keyed by the virtual model the
// caller requested.
//
// A routing rule picks one chain (primary plus fallbacks) for a virtual model such as
// "standard". Each rung of that chain is a different model, and the same abstract effort does not
// mean the same thing on each of them. The policy names the native effort each rung must receive,
// and the PreLLMHook writes it. Core runs PreLLMHook on the primary and again on every fallback,
// with that rung's provider and model already on the request, so the hook sees each rung once.
//
// Core builds each fallback request with a shallow copy (prepareFallbackRequest): Params and
// Params.Reasoning are the same pointers for every attempt. The hook therefore never writes into
// the incoming request; it clones the request, Params and Reasoning before it writes.
//
// The policy is a JSON file named by BIFROST_EFFORT_POLICY, read once when the plugin starts. A
// missing variable means the feature is off. A file that cannot be read or does not validate is
// logged once and ignored: every request passes through unchanged, the router never fails on it.
// See docs/effort-policy.md.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/maximhq/bifrost/core/schemas"
)

// EffortPolicyEnvVar names the environment variable that holds the policy file path.
const EffortPolicyEnvVar = "BIFROST_EFFORT_POLICY"

const (
	effortClientIgnore    = "ignore"
	effortClientTranslate = "translate"
	// effortOmit removes the reasoning effort (and budget) from the request, so the provider
	// gets no reasoning field and uses its own default.
	effortOmit = "omit"
	// EffortPolicySkipErrorType marks the short-circuit error of a skipped rung.
	EffortPolicySkipErrorType = "effort_policy_skip"
	effortPolicyLogPrefix     = "effort-policy: "
)

// effortRank orders the abstract levels, used only for a rung cap. "off" ranks with "none".
var effortRank = map[string]int{
	"none": 0, "off": 0, "minimal": 1, "low": 2, "medium": 3, "high": 4, "xhigh": 5, "max": 6,
}

// EffortPolicy is the whole policy file.
type EffortPolicy struct {
	Comment string `json:"_comment,omitempty"`
	Version int    `json:"version"`
	// Enabled false turns the whole policy off (rollback without a new image).
	Enabled bool `json:"enabled"`
	// GateHeader, when set, limits the policy to requests that carry this header (canary).
	GateHeader    string                         `json:"gate_header,omitempty"`
	VirtualModels map[string]*EffortVirtualModel `json:"virtual_models"`
}

// EffortVirtualModel is the policy of one virtual model. Its -cloud and -local routing twins
// share it, because the key is the model the caller requested, not the rule name.
type EffortVirtualModel struct {
	Comment string `json:"_comment,omitempty"`
	// Enabled nil means true.
	Enabled *bool `json:"enabled,omitempty"`
	// Client is "ignore" (default: the client effort is dropped, the policy decides) or
	// "translate" (the client effort is the abstract level, mapped per rung through Levels).
	Client string `json:"client,omitempty"`
	// DefaultLevel is used when a rung has no Effort, or with "translate" when the client sends
	// no effort.
	DefaultLevel string       `json:"default_level,omitempty"`
	Rungs        []EffortRung `json:"rungs"`
}

// EffortRung is the effort for one (provider, model) of the chain.
type EffortRung struct {
	Comment string `json:"_comment,omitempty"`
	// Provider empty matches any provider that serves Model (for example two accounts of the
	// same ChatGPT model).
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model"`
	// Effort is the native value written to the reasoning effort: a level, "none", "off", or
	// "omit" (no reasoning field). Empty means DefaultLevel.
	Effort string `json:"effort,omitempty"`
	// Levels maps a client level to this rung's native effort, used with client "translate".
	Levels map[string]string `json:"levels,omitempty"`
	// Cap lowers this rung only, never the other rungs (for example Haiku "medium").
	Cap string `json:"cap,omitempty"`
	// ThinkingBudget sets the reasoning budget in tokens (Anthropic budget thinking).
	ThinkingBudget *int `json:"thinking_budget,omitempty"`
	// Skip makes the hook refuse this rung with a short-circuit error; core moves to the next
	// fallback (a capability floor).
	Skip bool `json:"skip,omitempty"`
}

// ParseEffortPolicy decodes and validates a policy. Unknown fields are an error, so a typo
// disables the policy instead of silently dropping a rule.
func ParseEffortPolicy(data []byte) (*EffortPolicy, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var policy EffortPolicy
	if err := dec.Decode(&policy); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if policy.Version != 1 {
		return nil, fmt.Errorf("unsupported version %d (want 1)", policy.Version)
	}
	policy.GateHeader = strings.ToLower(strings.TrimSpace(policy.GateHeader))
	for name, vm := range policy.VirtualModels {
		if vm == nil {
			return nil, fmt.Errorf("virtual model %q: empty entry", name)
		}
		if vm.Client != "" && vm.Client != effortClientIgnore && vm.Client != effortClientTranslate {
			return nil, fmt.Errorf("virtual model %q: client must be %q or %q, got %q", name, effortClientIgnore, effortClientTranslate, vm.Client)
		}
		seen := make(map[string]bool, len(vm.Rungs))
		for i, rung := range vm.Rungs {
			if rung.Model == "" {
				return nil, fmt.Errorf("virtual model %q rung %d: model is required", name, i)
			}
			key := rung.Provider + "/" + rung.Model
			if seen[key] {
				return nil, fmt.Errorf("virtual model %q: rung %s listed twice", name, key)
			}
			seen[key] = true
			if _, ok := effortRank[rung.Cap]; rung.Cap != "" && !ok {
				return nil, fmt.Errorf("virtual model %q rung %s: unknown cap %q", name, key, rung.Cap)
			}
			if rung.ThinkingBudget != nil && *rung.ThinkingBudget <= 0 {
				return nil, fmt.Errorf("virtual model %q rung %s: thinking_budget must be positive", name, key)
			}
		}
	}
	return &policy, nil
}

// LoadEffortPolicy reads and parses a policy file.
func LoadEffortPolicy(path string) (*EffortPolicy, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseEffortPolicy(data)
}

// loadEffortPolicyFromEnv returns the policy named by BIFROST_EFFORT_POLICY, or nil (pass-through)
// when the variable is unset or the file is bad. A bad file is one log line, never a failure.
func loadEffortPolicyFromEnv(logger schemas.Logger) *EffortPolicy {
	path := strings.TrimSpace(os.Getenv(EffortPolicyEnvVar))
	if path == "" {
		return nil
	}
	policy, err := LoadEffortPolicy(path)
	if err != nil {
		logger.Error("[Routing] effort policy %s not loaded, reasoning passes through unchanged: %v", path, err)
		return nil
	}
	logger.Info("[Routing] effort policy loaded from %s: enabled=%t gate_header=%q virtual_models=%d", path, policy.Enabled, policy.GateHeader, len(policy.VirtualModels))
	return policy
}

// SetEffortPolicy replaces the active policy; nil turns it off.
func (p *RoutingPlugin) SetEffortPolicy(policy *EffortPolicy) {
	p.effortPolicy.Store(policy)
}

// lookup finds the policy of a requested model, also without a "provider/" prefix.
func (policy *EffortPolicy) lookup(requested string) (string, *EffortVirtualModel) {
	if vm := policy.VirtualModels[requested]; vm != nil {
		return requested, vm
	}
	if i := strings.LastIndex(requested, "/"); i >= 0 {
		name := requested[i+1:]
		if vm := policy.VirtualModels[name]; vm != nil {
			return name, vm
		}
	}
	return "", nil
}

// findRung prefers an exact provider match over a rung without a provider.
func (vm *EffortVirtualModel) findRung(provider schemas.ModelProvider, model string) *EffortRung {
	var anyProvider *EffortRung
	for i := range vm.Rungs {
		rung := &vm.Rungs[i]
		if rung.Model != model {
			continue
		}
		if rung.Provider == string(provider) {
			return rung
		}
		if rung.Provider == "" && anyProvider == nil {
			anyProvider = rung
		}
	}
	return anyProvider
}

// nativeEffort returns the effort to write on this rung and the abstract level it came from.
//
//   - client "ignore": Effort, else DefaultLevel. The client value is dropped.
//   - client "translate": the level is the client effort, else DefaultLevel; the native value is
//     Levels[level], else Effort (a fixed override for this rung), else the level itself.
//
// Cap then lowers this rung only.
func (vm *EffortVirtualModel) nativeEffort(rung *EffortRung, clientEffort string) (native, level string) {
	level = vm.DefaultLevel
	if vm.Client == effortClientTranslate {
		if clientEffort != "" {
			level = clientEffort
		}
		if mapped, ok := rung.Levels[level]; ok {
			native = mapped
		} else if rung.Effort != "" {
			native = rung.Effort
		} else {
			native = level
		}
	} else if rung.Effort != "" {
		native = rung.Effort
	} else {
		native = vm.DefaultLevel
	}
	if capRank, ok := effortRank[rung.Cap]; ok && rung.Cap != "" {
		if rank, known := effortRank[native]; known && rank > capRank {
			native = rung.Cap
		}
	}
	return native, level
}

// gateOpen reports whether the canary header allows the policy on this request.
func (policy *EffortPolicy) gateOpen(ctx *schemas.BifrostContext) bool {
	if policy.GateHeader == "" {
		return true
	}
	headers, _ := ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)
	switch strings.ToLower(strings.TrimSpace(headers[policy.GateHeader])) {
	case "", "0", "false", "off", "no":
		return false
	}
	return true
}

// applyEffortPolicy is the PreLLMHook body. It returns the request to send (a clone when it
// writes) and a short-circuit for a skipped rung. Anything it does not recognise passes through.
func (p *RoutingPlugin) applyEffortPolicy(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit) {
	policy := p.effortPolicy.Load()
	if policy == nil || !policy.Enabled || ctx == nil || req == nil {
		return req, nil
	}
	// Large-payload mode streams the body unparsed: there is no Params to rewrite.
	if largePayload, _ := ctx.Value(schemas.BifrostContextKeyLargePayloadMode).(bool); largePayload {
		return req, nil
	}

	var provider schemas.ModelProvider
	var model, clientEffort string
	switch {
	case req.ChatRequest != nil && (req.RequestType == schemas.ChatCompletionRequest || req.RequestType == schemas.ChatCompletionStreamRequest):
		provider, model = req.ChatRequest.Provider, req.ChatRequest.Model
		if params := req.ChatRequest.Params; params != nil && params.Reasoning != nil && params.Reasoning.Effort != nil {
			clientEffort = *params.Reasoning.Effort
		}
	case req.ResponsesRequest != nil && (req.RequestType == schemas.ResponsesRequest || req.RequestType == schemas.ResponsesStreamRequest):
		provider, model = req.ResponsesRequest.Provider, req.ResponsesRequest.Model
		if params := req.ResponsesRequest.Params; params != nil && params.Reasoning != nil && params.Reasoning.Effort != nil {
			clientEffort = *params.Reasoning.Effort
		}
	default:
		return req, nil
	}

	requested, _ := ctx.Value(schemas.BifrostContextKeyRequestedModel).(string)
	virtual, vm := policy.lookup(requested)
	if vm == nil || (vm.Enabled != nil && !*vm.Enabled) || !policy.gateOpen(ctx) {
		return req, nil
	}
	rung := vm.findRung(provider, model)
	if rung == nil {
		return req, nil
	}

	if rung.Skip {
		message := fmt.Sprintf("%srung %s/%s skipped for virtual model %s", effortPolicyLogPrefix, provider, model, virtual)
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineRoutingRule, schemas.LogLevelInfo, message)
		// AllowFallbacks stays nil, so core goes on with the next fallback.
		return req, &schemas.LLMPluginShortCircuit{Error: &schemas.BifrostError{
			IsBifrostError: true,
			Type:           schemas.Ptr(EffortPolicySkipErrorType),
			Error: &schemas.ErrorField{
				Type:    schemas.Ptr(EffortPolicySkipErrorType),
				Message: message,
			},
		}}
	}

	native, level := vm.nativeEffort(rung, clientEffort)
	if native == "" {
		return req, nil
	}
	out := cloneWithEffort(req, native, rung.ThinkingBudget)
	budget := "-"
	if rung.ThinkingBudget != nil && native != effortOmit {
		budget = fmt.Sprint(*rung.ThinkingBudget)
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineRoutingRule, schemas.LogLevelInfo, fmt.Sprintf(
		"%svirtual=%s rung=%s/%s client=%q level=%q effort=%q budget=%s",
		effortPolicyLogPrefix, virtual, provider, model, clientEffort, level, native, budget))
	return out, nil
}

// cloneWithEffort copies the request, its inner request, Params and Reasoning, and writes the
// effort into the copy. The incoming objects are never modified: core shares them across attempts.
func cloneWithEffort(req *schemas.BifrostRequest, native string, budget *int) *schemas.BifrostRequest {
	out := *req
	var effort *string
	var maxTokens *int
	if native != effortOmit {
		effort = schemas.Ptr(native)
		if budget != nil {
			maxTokens = schemas.Ptr(*budget)
		}
	}
	if req.ChatRequest != nil {
		chat := *req.ChatRequest
		params := schemas.ChatParameters{}
		if chat.Params != nil {
			params = *chat.Params
		}
		reasoning := schemas.ChatReasoning{}
		if params.Reasoning != nil {
			reasoning = *params.Reasoning
		}
		reasoning.Effort, reasoning.MaxTokens = effort, maxTokens
		params.Reasoning = &reasoning
		if reasoning == (schemas.ChatReasoning{}) {
			// "omit" on a request with no other reasoning field: send no reasoning at all.
			params.Reasoning = nil
		}
		chat.Params = &params
		out.ChatRequest = &chat
	}
	if req.ResponsesRequest != nil {
		responses := *req.ResponsesRequest
		params := schemas.ResponsesParameters{}
		if responses.Params != nil {
			params = *responses.Params
		}
		reasoning := schemas.ResponsesParametersReasoning{}
		if params.Reasoning != nil {
			reasoning = *params.Reasoning
		}
		reasoning.Effort, reasoning.MaxTokens = effort, maxTokens
		params.Reasoning = &reasoning
		if reasoning == (schemas.ResponsesParametersReasoning{}) {
			params.Reasoning = nil
		}
		responses.Params = &params
		out.ResponsesRequest = &responses
	}
	return &out
}
