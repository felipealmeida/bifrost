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
// Core builds each fallback request with a shallow copy (prepareFallbackRequest): Params,
// Params.Reasoning and Params.ExtraParams are the same objects for every attempt, and some
// converters delete keys from ExtraParams. The hook therefore never writes into the incoming
// request; it copies the request, Params, Reasoning and (deeply) ExtraParams before it writes.
//
// The policy is a JSON file named by BIFROST_EFFORT_POLICY, read once when the plugin starts. A
// missing variable means the feature is off. A file that cannot be read or does not validate is
// logged once and ignored as a whole: every request passes through unchanged, the router never
// fails on it. A parsed policy is never modified; replacing it swaps the pointer.
// See docs/effort-policy.md.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/maximhq/bifrost/core/providers/anthropic"
	"github.com/maximhq/bifrost/core/schemas"
)

// EffortPolicyEnvVar names the environment variable that holds the policy file path.
const EffortPolicyEnvVar = "BIFROST_EFFORT_POLICY"

const (
	effortClientIgnore    = "ignore"
	effortClientTranslate = "translate"
	// effortOmit removes the whole reasoning object (and the native thinking / effort fields in
	// ExtraParams) from the attempt, so the provider applies its own default. It does NOT disable
	// thinking: Opus and Sonnet 5.5 think adaptively by default.
	effortOmit            = "omit"
	effortPolicyLogPrefix = "effort-policy: "
	// minThinkingBudget is Anthropic's minimum budget_tokens.
	minThinkingBudget = anthropic.MinimumReasoningMaxTokens
	// maxLoggedEffortLen bounds a client-supplied effort string in log lines.
	maxLoggedEffortLen = 16
)

// effortRank holds the known levels and orders them for a rung cap. "off" ranks with "none".
var effortRank = map[string]int{
	"none": 0, "off": 0, "minimal": 1, "low": 2, "medium": 3, "high": 4, "xhigh": 5, "max": 6,
}

// isEffortLevel reports a known level (not "omit").
func isEffortLevel(v string) bool { _, ok := effortRank[v]; return ok }

// isEffortValue reports a value a rung may write: a known level or "omit".
func isEffortValue(v string) bool { return v == effortOmit || isEffortLevel(v) }

// disablesReasoning reports a value that turns reasoning off or removes it.
func disablesReasoning(v string) bool { return v == "none" || v == "off" || v == effortOmit }

// EffortPolicy is the whole policy file.
type EffortPolicy struct {
	Comment string `json:"_comment,omitempty"`
	Version int    `json:"version"`
	// Enabled false turns the whole policy off (rollback; read at start, so it needs a restart).
	Enabled bool `json:"enabled"`
	// GateHeader, when present, limits the policy to requests that carry this header (canary).
	// Absent means no gate. Present but null, blank, not a string or not an HTTP token is an
	// error, never an open gate.
	GateHeader presentField `json:"gate_header"`
	// ProviderAliases maps a provider (account) name to a logical provider. Rungs whose
	// providers share a logical provider count as one provider for the one-model-per-provider
	// rule (for example both ChatGPT accounts -> "chatgpt").
	ProviderAliases map[string]string              `json:"provider_aliases,omitempty"`
	VirtualModels   map[string]*EffortVirtualModel `json:"virtual_models"`

	gateHeader string // normalized GateHeader, "" when there is no gate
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
	// no (known) effort.
	DefaultLevel string       `json:"default_level,omitempty"`
	Rungs        []EffortRung `json:"rungs"`
}

// EffortRung is the effort for one (provider, model) of the chain.
type EffortRung struct {
	Comment string `json:"_comment,omitempty"`
	// Provider empty matches any provider that serves Model (for example two accounts of the
	// same ChatGPT model). Such a rung cannot be checked against the one-model-per-provider rule.
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model"`
	// Effort is the native value written to the reasoning effort: a level, "none", "off", or
	// "omit". Empty means DefaultLevel.
	Effort string `json:"effort,omitempty"`
	// Levels maps a client level to this rung's native effort, used with client "translate".
	Levels map[string]string `json:"levels,omitempty"`
	// Cap lowers this rung only, never the other rungs (for example Haiku "medium").
	Cap string `json:"cap,omitempty"`
	// ThinkingBudget sets the reasoning budget in tokens, for Anthropic budget thinking (Haiku
	// 4.5). The converter uses the budget instead of the effort, so it needs an explicit
	// positive Effort and excludes Cap; adaptive-only models ignore it and reject it here.
	ThinkingBudget *int `json:"thinking_budget,omitempty"`
	// Skip is not supported (review S3): parsed only to reject it (any value, null included)
	// with a clear message.
	Skip presentField `json:"skip"`
}

// ParseEffortPolicy decodes and validates a policy. Any bad entry rejects the whole policy.
func ParseEffortPolicy(data []byte) (*EffortPolicy, error) {
	// encoding/json keeps the LAST of duplicate members and matches field names
	// case-insensitively, so a bad value followed by a good one (or "gate_header" next to
	// "Gate_Header") would pass validation. Duplicates are rejected before struct decoding.
	if err := rejectDuplicateMembers(data); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var policy EffortPolicy
	if err := dec.Decode(&policy); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("decode: trailing data after the policy object")
	}
	if err := policy.validate(); err != nil {
		return nil, err
	}
	return &policy, nil
}

func (policy *EffortPolicy) validate() error {
	if policy.Version != 1 {
		return fmt.Errorf("unsupported version %d (want 1)", policy.Version)
	}
	if policy.GateHeader.set {
		var header string
		if err := json.Unmarshal(policy.GateHeader.raw, &header); err != nil || string(policy.GateHeader.raw) == "null" {
			return fmt.Errorf("gate_header must be a header name string, got %s (omit the field for no gate)", policy.GateHeader.raw)
		}
		if !isHTTPToken(header) {
			return fmt.Errorf("gate_header %q is not an HTTP header name (RFC 7230 token); omit the field for no gate", header)
		}
		policy.gateHeader = strings.ToLower(header)
	}
	for account, logical := range policy.ProviderAliases {
		if strings.TrimSpace(account) == "" || strings.TrimSpace(logical) == "" {
			return fmt.Errorf("provider_aliases: blank name in %q -> %q", account, logical)
		}
	}
	for name, vm := range policy.VirtualModels {
		if err := policy.validateVirtualModel(name, vm); err != nil {
			return fmt.Errorf("virtual model %q: %w", name, err)
		}
	}
	return nil
}

func (policy *EffortPolicy) validateVirtualModel(name string, vm *EffortVirtualModel) error {
	if strings.TrimSpace(name) == "" || name != strings.TrimSpace(name) || strings.Contains(name, "/") {
		return errors.New("name must be non-blank, without surrounding spaces or '/'")
	}
	if vm == nil {
		return errors.New("empty entry")
	}
	if vm.Client != "" && vm.Client != effortClientIgnore && vm.Client != effortClientTranslate {
		return fmt.Errorf("client must be %q or %q, got %q", effortClientIgnore, effortClientTranslate, vm.Client)
	}
	if vm.DefaultLevel != "" && !isEffortValue(vm.DefaultLevel) {
		return fmt.Errorf("unknown default_level %q", vm.DefaultLevel)
	}
	if vm.Client == effortClientTranslate && vm.DefaultLevel == effortOmit {
		return errors.New(`default_level "omit" is not a level for client "translate"`)
	}
	seen := make(map[string]bool, len(vm.Rungs))
	modelByProvider := make(map[string]string, len(vm.Rungs))
	for i := range vm.Rungs {
		rung := &vm.Rungs[i]
		key := rung.Provider + "/" + rung.Model
		if err := vm.validateRung(rung); err != nil {
			return fmt.Errorf("rung %d (%s): %w", i, key, err)
		}
		if seen[key] {
			return fmt.Errorf("rung %s listed twice", key)
		}
		seen[key] = true
		if rung.Provider == "" {
			continue
		}
		logical := policy.logicalProvider(rung.Provider)
		if other, ok := modelByProvider[logical]; ok && other != rung.Model {
			return fmt.Errorf("provider %q has two models (%s, %s): one model per provider per virtual model", logical, other, rung.Model)
		}
		modelByProvider[logical] = rung.Model
	}
	return nil
}

func (vm *EffortVirtualModel) validateRung(rung *EffortRung) error {
	if strings.TrimSpace(rung.Model) == "" || rung.Model != strings.TrimSpace(rung.Model) {
		return errors.New("model is required and must not have surrounding spaces")
	}
	if rung.Provider != strings.TrimSpace(rung.Provider) {
		return errors.New("provider must not have surrounding spaces")
	}
	if rung.Skip.set {
		return errors.New(`"skip" is not supported until the all-skipped and session-affinity semantics are specified (review S3); remove it`)
	}
	if rung.Effort != "" && !isEffortValue(rung.Effort) {
		return fmt.Errorf("unknown effort %q", rung.Effort)
	}
	for client, native := range rung.Levels {
		if !isEffortLevel(client) {
			return fmt.Errorf("levels: unknown client level %q", client)
		}
		if !isEffortValue(native) {
			return fmt.Errorf("levels: unknown effort %q for %q", native, client)
		}
	}
	if rung.Cap != "" && !isEffortLevel(rung.Cap) {
		return fmt.Errorf("unknown cap %q", rung.Cap)
	}
	if rung.ThinkingBudget != nil {
		switch {
		case *rung.ThinkingBudget < minThinkingBudget:
			return fmt.Errorf("thinking_budget %d is below the provider minimum %d", *rung.ThinkingBudget, minThinkingBudget)
		case rung.Effort == "" || disablesReasoning(rung.Effort):
			return errors.New("thinking_budget needs an explicit effort that enables reasoning (the budget replaces it on the wire)")
		case len(rung.Levels) > 0 || vm.Client == effortClientTranslate:
			return errors.New(`thinking_budget is a fixed budget and cannot be combined with "levels" or client "translate"`)
		case rung.Cap != "":
			return errors.New("thinking_budget and cap contradict each other: the budget wins on the wire")
		case anthropic.DefaultAdaptiveOnlyThinking(rung.Model):
			return errors.New("thinking_budget is ignored by adaptive-only models (Opus 4.7+, Sonnet 5+): use effort")
		}
	}
	return nil
}

// rejectDuplicateMembers walks the whole document and fails on duplicate object members before
// struct decoding, because encoding/json keeps the LAST of duplicates and so would let a bad value
// followed by a good one pass validation.
//
//   - Struct objects (the policy, a virtual model, a rung): two names that encoding/json would bind
//     to the same field are duplicates. The comparison is jsonFoldName, the same folding the decoder
//     applies (ASCII case plus Unicode simple folding: "verſion" binds to "version", the Kelvin sign
//     to "k").
//   - Identifier maps (virtual_models, provider_aliases, levels): only EXACT duplicates are rejected.
//     Their keys are looked up case-sensitively at runtime, so "Heavy" and "heavy" are two entries.
func rejectDuplicateMembers(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return walkJSONValue(dec, "$", false)
}

// identifierMapFields are the struct members whose value is a map keyed by identifiers.
var identifierMapFields = map[string]bool{
	jsonFoldName("virtual_models"):   true,
	jsonFoldName("provider_aliases"): true,
	jsonFoldName("levels"):           true,
}

// jsonFoldName folds a member name the way encoding/json does when it matches a struct field
// (encoding/json fold.go appendFoldedName: ASCII upper-casing, and for other runes the smallest
// rune of the unicode.SimpleFold orbit).
func jsonFoldName(name string) string {
	var b strings.Builder
	for _, r := range name {
		if r < utf8.RuneSelf {
			if 'a' <= r && r <= 'z' {
				r -= 'a' - 'A'
			}
			b.WriteRune(r)
			continue
		}
		for {
			r2 := unicode.SimpleFold(r)
			if r2 <= r {
				r = r2
				break
			}
			r = r2
		}
		b.WriteRune(r)
	}
	return b.String()
}

func walkJSONValue(dec *json.Decoder, path string, isMap bool) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]string{}
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, _ := keyTok.(string)
			compare := key
			if !isMap {
				compare = jsonFoldName(key)
			}
			if prev, dup := seen[compare]; dup {
				return fmt.Errorf("duplicate member %q (and %q) in %s", key, prev, path)
			}
			seen[compare] = key
			childIsMap := !isMap && identifierMapFields[jsonFoldName(key)]
			if err := walkJSONValue(dec, path+"."+key, childIsMap); err != nil {
				return err
			}
		}
	case '[':
		for i := 0; dec.More(); i++ {
			if err := walkJSONValue(dec, fmt.Sprintf("%s[%d]", path, i), false); err != nil {
				return err
			}
		}
	}
	_, err = dec.Token() // closing delimiter
	return err
}

// presentField records whether a JSON field was present at all, and its raw value. A plain
// pointer cannot tell an absent field from an explicit null; this can, because encoding/json
// calls UnmarshalJSON for a present field even when its value is null.
type presentField struct {
	set bool
	raw json.RawMessage
}

func (f *presentField) UnmarshalJSON(data []byte) error {
	f.set = true
	f.raw = append(json.RawMessage(nil), data...)
	return nil
}

// isHTTPToken reports an RFC 7230 token: one or more tchar
// ("!#$%&'*+-.^_`|~", DIGIT, ALPHA), which is what a header field name must be.
func isHTTPToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

func (policy *EffortPolicy) logicalProvider(provider string) string {
	if logical, ok := policy.ProviderAliases[provider]; ok {
		return logical
	}
	return provider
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
	logger.Info("[Routing] effort policy loaded from %s: enabled=%t gate_header=%q virtual_models=%d", path, policy.Enabled, policy.gateHeader, len(policy.VirtualModels))
	return policy
}

// setEffortPolicy replaces the active policy (tests only; production loads it once in Init).
// The plugin takes ownership: the policy must not be modified afterwards.
func (p *RoutingPlugin) setEffortPolicy(policy *EffortPolicy) {
	p.effortPolicy.Store(policy)
}

// lookup finds the policy of a requested model, also without a "provider/" prefix.
func (policy *EffortPolicy) lookup(requested string) (string, *EffortVirtualModel) {
	if requested == "" {
		return "", nil
	}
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
//   - client "translate": the level is the client effort when it is a known level, else
//     DefaultLevel; the native value is Levels[level], else Effort (a fixed override for this
//     rung), else the level itself.
//
// Cap then lowers this rung only.
func (vm *EffortVirtualModel) nativeEffort(rung *EffortRung, clientEffort string) (native, level string) {
	level = vm.DefaultLevel
	if vm.Client == effortClientTranslate {
		if isEffortLevel(clientEffort) {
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
	if policy.gateHeader == "" {
		return true
	}
	headers, _ := ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)
	switch strings.ToLower(strings.TrimSpace(headers[policy.gateHeader])) {
	case "", "0", "false", "off", "no":
		return false
	}
	return true
}

// boundedEffort shortens a client-controlled string before it is logged.
func boundedEffort(v string) string {
	if len(v) > maxLoggedEffortLen {
		return v[:maxLoggedEffortLen] + "..."
	}
	return v
}

// applyEffortPolicy is the PreLLMHook body. It returns the request to send: a copy when it
// writes, the incoming request otherwise. Anything it does not recognise passes through.
func (p *RoutingPlugin) applyEffortPolicy(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) *schemas.BifrostRequest {
	out := p.applyEffortPolicyToAttempt(ctx, req)
	if ctx != nil {
		// Per attempt, true or false: core reuses the context across the fallback chain, so the
		// previous attempt's value must never survive into this one. OWNERSHIP: this assumes one
		// BifrostContext per request, attempts in sequence (the HTTP gateway). Two requests that
		// share one context concurrently (Go SDK calls with a nil context reuse bifrost.ctx,
		// core/bifrost.go ResponsesRequest) could read each other's value; the policy is not
		// supported there. Read by the Anthropic egress
		// (core/providers/anthropic/responses.go reasoningPolicyOverride), which otherwise restores
		// the caller's native thinking / effort from the Anthropic Messages ingress over ours.
		ctx.SetValue(schemas.BifrostContextKeyReasoningPolicyOverride, out != req)
	}
	return out
}

func (p *RoutingPlugin) applyEffortPolicyToAttempt(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) *schemas.BifrostRequest {
	policy := p.effortPolicy.Load()
	if policy == nil || !policy.Enabled || ctx == nil || req == nil {
		return req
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
		return req
	}

	requested, _ := ctx.Value(schemas.BifrostContextKeyRequestedModel).(string)
	virtual, vm := policy.lookup(requested)
	if vm == nil || (vm.Enabled != nil && !*vm.Enabled) || !policy.gateOpen(ctx) {
		return req
	}
	rung := vm.findRung(provider, model)
	if rung == nil {
		return req
	}

	// Large-payload mode streams the body unparsed, and raw-body mode sends the caller's bytes:
	// in both the parsed Params never reach the wire, so the policy cannot apply.
	largePayload, _ := ctx.Value(schemas.BifrostContextKeyLargePayloadMode).(bool)
	rawBody, _ := ctx.Value(schemas.BifrostContextKeyUseRawRequestBody).(bool)
	if largePayload || rawBody {
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineRoutingRule, schemas.LogLevelInfo, fmt.Sprintf(
			"%sbypassed for virtual=%s rung=%s/%s: request body is not parsed (large_payload=%t raw_body=%t)",
			effortPolicyLogPrefix, virtual, provider, model, largePayload, rawBody))
		return req
	}

	native, level := vm.nativeEffort(rung, clientEffort)
	if native == "" {
		return req
	}
	var budget *int
	if !disablesReasoning(native) {
		budget = rung.ThinkingBudget
	}
	out := cloneWithEffort(req, native, budget)
	budgetLog := "-"
	if budget != nil {
		budgetLog = fmt.Sprint(*budget)
	}
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineRoutingRule, schemas.LogLevelInfo, fmt.Sprintf(
		"%svirtual=%s rung=%s/%s client=%q level=%q effort=%q budget=%s",
		effortPolicyLogPrefix, virtual, provider, model, boundedEffort(clientEffort), level, native, budgetLog))
	return out
}

// conflictingExtraParams are native reasoning fields a caller may put in ExtraParams. They would
// override (or, for Anthropic "thinking", rebuild) the reasoning the policy writes, so they are
// removed from the attempt copy. output_config is handled separately: only its "effort" member.
var conflictingExtraParams = []string{"thinking", "reasoning", "reasoning_effort"}

// policyExtraParams returns a deep copy of extra without the native reasoning fields. The copy
// keeps converters that delete keys (Anthropic deletes top_k, speed, ...) from touching the
// caller's map, which core shares with every fallback attempt.
func policyExtraParams(extra map[string]any) map[string]any {
	if extra == nil {
		return nil
	}
	out, _ := deepCopyJSONValue(extra).(map[string]any)
	for _, key := range conflictingExtraParams {
		delete(out, key)
	}
	if raw, ok := out["output_config"]; ok {
		if oc, ok := jsonObjectOf(raw); ok && len(oc) > 0 {
			delete(oc, "effort")
			if len(oc) == 0 {
				delete(out, "output_config")
			} else {
				out["output_config"] = oc
			}
		} else {
			// null, a typed nil, a scalar or a string that is not exactly one JSON object: the
			// final passthrough merge would REPLACE the whole generated output_config with it,
			// erasing the policy effort (and an output format). Dropped from the attempt copy.
			delete(out, "output_config")
		}
	}
	return out
}

// jsonObjectOf returns v as a fresh map[string]any when it is, or encodes to, a JSON object:
// map[string]any, map[string]string, json.RawMessage, []byte, a JSON string of an object, or any
// struct/map the JSON encoder accepts. Numbers are kept exact (json.Number). The final request
// merge (MergeExtraParamsIntoJSON) marshals whatever concrete type is stored, so normalizing every
// shape here is what keeps a caller's output_config.effort from overriding the policy.
func jsonObjectOf(v any) (map[string]any, bool) {
	switch t := v.(type) {
	case nil:
		return nil, false
	case map[string]any:
		return t, t != nil
	case map[string]string:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = val
		}
		return out, true
	}
	var data []byte
	switch t := v.(type) {
	case json.RawMessage:
		data = t
	case []byte:
		data = t
	case string:
		data = []byte(t)
	default:
		encoded, err := json.Marshal(t)
		if err != nil {
			return nil, false
		}
		data = encoded
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil || out == nil {
		return nil, false
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, false // trailing data: not one JSON object
	}
	return out, true
}

// deepCopyJSONValue copies the JSON-shaped containers the converters can mutate: maps, slices and
// raw JSON bytes. Other values (strings, numbers, typed structs held by pointer) are shared.
func deepCopyJSONValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = deepCopyJSONValue(val)
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(t))
		for k, val := range t {
			out[k] = val
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(t))
		for i, val := range t {
			out[i], _ = deepCopyJSONValue(val).(map[string]any)
		}
		return out
	case []string:
		return append([]string(nil), t...)
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = deepCopyJSONValue(val)
		}
		return out
	case json.RawMessage:
		return append(json.RawMessage(nil), t...)
	case []byte:
		return append([]byte(nil), t...)
	default:
		return v
	}
}

// cloneWithEffort copies the request, its inner request, Params, Reasoning and ExtraParams, and
// writes the effort into the copy. The incoming objects are never modified: core shares them
// across attempts. "omit" removes the whole reasoning object from the copy.
// keepThinkingType reports whether the caller's thinking type survives on this attempt. Only
// "between_tools" exists today. It is kept for a positive effort without a fixed budget on a model
// that accepts it (Sonnet 5.5 by name); everywhere else it is cleared, so Opus takes its adaptive
// path and Haiku derives a budget from the effort instead of falling back to disabled thinking.
// none/off clear it too (the policy turns reasoning off), and so does a fixed budget, which the
// Anthropic converters would otherwise discard in favour of the type.
func keepThinkingType(thinkingType *string, native string, budget *int, model string) bool {
	return thinkingType != nil && *thinkingType == "between_tools" && budget == nil &&
		!disablesReasoning(native) && anthropic.DefaultSupportsBetweenToolsThinking(model)
}

// policyInput copies a Responses input when a system/developer item carries a per-message
// output_config.effort (Anthropic mid-conversation override), which the Anthropic egress emits as a
// per-turn effort that would override the policy on this rung. Text-bearing items keep their text
// without the override; effort-only items are dropped. The caller's history is never modified: a
// new slice is returned, items are copied by value, and the input is returned as is when nothing
// needs to change.
func policyInput(input []schemas.ResponsesMessage) []schemas.ResponsesMessage {
	changed := false
	for i := range input {
		if input[i].OutputConfig != nil {
			changed = true
			break
		}
	}
	if !changed {
		return input
	}
	out := make([]schemas.ResponsesMessage, 0, len(input))
	for i := range input {
		item := input[i]
		if item.OutputConfig == nil {
			out = append(out, item)
			continue
		}
		if item.IsEffortOnlySystemItem() {
			continue
		}
		item.OutputConfig = nil
		out = append(out, item)
	}
	return out
}

func cloneWithEffort(req *schemas.BifrostRequest, native string, budget *int) *schemas.BifrostRequest {
	out := *req
	omit := native == effortOmit
	if req.ChatRequest != nil {
		chat := *req.ChatRequest
		params := schemas.ChatParameters{}
		if chat.Params != nil {
			params = *chat.Params
		}
		params.ExtraParams = policyExtraParams(params.ExtraParams)
		if omit {
			params.Reasoning = nil
		} else {
			reasoning := schemas.ChatReasoning{}
			if params.Reasoning != nil {
				reasoning = *params.Reasoning
			}
			reasoning.Effort, reasoning.MaxTokens = schemas.Ptr(native), copyIntPtr(budget)
			if !keepThinkingType(reasoning.Type, native, budget, chat.Model) {
				reasoning.Type = nil
			}
			params.Reasoning = &reasoning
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
		params.ExtraParams = policyExtraParams(params.ExtraParams)
		responses.Input = policyInput(responses.Input)
		if omit {
			params.Reasoning = nil
		} else {
			reasoning := schemas.ResponsesParametersReasoning{}
			if params.Reasoning != nil {
				reasoning = *params.Reasoning
			}
			reasoning.Effort, reasoning.MaxTokens = schemas.Ptr(native), copyIntPtr(budget)
			if !keepThinkingType(reasoning.Type, native, budget, responses.Model) {
				reasoning.Type = nil
			}
			params.Reasoning = &reasoning
		}
		responses.Params = &params
		out.ResponsesRequest = &responses
	}
	return &out
}

func copyIntPtr(v *int) *int {
	if v == nil {
		return nil
	}
	return schemas.Ptr(*v)
}
