//     ▄▄ ▄▄ ▄▄  ▄▄▄▄  ▄▄▄▄ ▄▄    ▄▄▄▄▄ ▄▄▄▄
//     ██ ██ ██ ██ ▄▄ ██ ▄▄ ██    ██▄▄  ██▄█▄   Copyright (c) 2026 Julian Storer
//   ▄▄█▀ ▀███▀ ▀███▀ ▀███▀ ██▄▄▄ ██▄▄▄ ██ ██   AGPL-3.0-or-later - see LICENSE

package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"juggler/internal/jlog"
)

// acpProtocolVersion is the ACP schema version this client negotiates. ACP is
// young and evolving; this is the version verified against a reference agent in
// the Phase 0 spike. Bump it as the spec settles.
const acpProtocolVersion = 1

// --- initialize -------------------------------------------------------------

type initializeParams struct {
	ProtocolVersion    int                `json:"protocolVersion"`
	ClientCapabilities clientCapabilities `json:"clientCapabilities"`
}

// clientCapabilities advertises what the *client* (juggler) will do for the
// agent. MVP declines fs + terminal so the agent runs fully self-contained;
// Phase 2 flips these on and routes fs/* + terminal/* through cmd/juggler/ops.
type clientCapabilities struct {
	FS       fsCapability `json:"fs"`
	Terminal bool         `json:"terminal"`
}

type fsCapability struct {
	ReadTextFile  bool `json:"readTextFile"`
	WriteTextFile bool `json:"writeTextFile"`
}

type initializeResult struct {
	ProtocolVersion   int             `json:"protocolVersion"`
	AgentCapabilities json.RawMessage `json:"agentCapabilities,omitempty"`
	AuthMethods       json.RawMessage `json:"authMethods,omitempty"`
}

// --- session/new ------------------------------------------------------------

type newSessionParams struct {
	Cwd        string `json:"cwd"`
	MCPServers []any  `json:"mcpServers"`
}

// newSessionResult keeps configOptions raw so that a list the turn path does
// not read can never fail its decode.
type newSessionResult struct {
	SessionID     string          `json:"sessionId"`
	ConfigOptions json.RawMessage `json:"configOptions,omitempty"`
}

// --- session/set_config_option ----------------------------------------------

type setConfigOptionParams struct {
	SessionID string `json:"sessionId"`
	ConfigID  string `json:"configId"`
	Value     string `json:"value"`
}

// --- session/prompt ---------------------------------------------------------

type promptParams struct {
	SessionID string         `json:"sessionId"`
	Prompt    []contentBlock `json:"prompt"`
}

// contentBlock is one piece of a prompt (MVP: text only).
type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

type promptResult struct {
	StopReason string `json:"stopReason"`
}

// --- session/cancel (notification) ------------------------------------------

type cancelParams struct {
	SessionID string `json:"sessionId"`
}

func setSessionOption(ctx context.Context, tr *transport, sessionID, id, value string) ([]configOption, error) {
	raw, err := tr.call(ctx, "session/set_config_option", setConfigOptionParams{
		SessionID: sessionID,
		ConfigID:  id,
		Value:     value,
	})
	if err != nil {
		return nil, err
	}
	var reply setConfigOptionResult
	if json.Unmarshal(raw, &reply) != nil || len(reply.ConfigOptions) == 0 || string(reply.ConfigOptions) == "null" {
		return nil, nil
	}
	return decodeConfigOptions(reply.ConfigOptions), nil
}

// startSession runs initialize + session/new with cwd as the session's working
// directory, and returns the new session.
func startSession(ctx context.Context, tr *transport, cwd string) (newSessionResult, error) {
	initRaw, err := tr.call(ctx, "initialize", initializeParams{
		ProtocolVersion: acpProtocolVersion,
		ClientCapabilities: clientCapabilities{
			FS:       fsCapability{ReadTextFile: false, WriteTextFile: false},
			Terminal: false,
		},
	})
	if err != nil {
		return newSessionResult{}, fmt.Errorf("acp initialize: %w", err)
	}
	var initRes initializeResult
	if err := json.Unmarshal(initRaw, &initRes); err != nil {
		return newSessionResult{}, fmt.Errorf("acp initialize: decode result: %w", err)
	}
	if initRes.ProtocolVersion != acpProtocolVersion {
		// Not fatal — most disagreements are backward-compatible — but worth a
		// breadcrumb since the spec is in flux.
		jlog.Info("[acp] agent negotiated protocol version %d (client uses %d)", initRes.ProtocolVersion, acpProtocolVersion)
	}

	newRaw, err := tr.call(ctx, "session/new", newSessionParams{
		Cwd:        cwd,
		MCPServers: []any{},
	})
	if err != nil {
		return newSessionResult{}, fmt.Errorf("acp session/new: %w", err)
	}
	var ns newSessionResult
	if err := json.Unmarshal(newRaw, &ns); err != nil {
		return newSessionResult{}, fmt.Errorf("acp session/new: decode result: %w", err)
	}
	if ns.SessionID == "" {
		return newSessionResult{}, errors.New("acp session/new: empty sessionId")
	}
	return ns, nil
}

// selectModel runs under the thread's submit gate, before sending the prompt.
func (s *session) selectModel(ctx context.Context, model, effort string) error {
	if model == "" {
		model = s.defaultModel
	}
	modelOption := findOption(s.options, "model")
	if model != "" && model != modelOption.CurrentValue {
		if err := s.selectOption(ctx, modelOption, model); err != nil {
			return err
		}
	}
	level := findOption(s.options, "thought_level")
	if level.ID == "" && effort == "" {
		return nil
	}
	if s.defaultEffort == nil {
		s.defaultEffort = make(map[string]string)
	}
	if _, known := s.defaultEffort[model]; !known {
		s.defaultEffort[model] = level.CurrentValue
	}
	if effort == "" {
		effort = s.defaultEffort[model]
		if !level.offers(effort) {
			return nil
		}
	}
	if effort != "" && effort != level.CurrentValue {
		return s.selectOption(ctx, level, effort)
	}
	return nil
}

func (s *session) selectOption(ctx context.Context, option configOption, value string) error {
	if !option.offers(value) {
		return fmt.Errorf("acp: agent no longer offers %q for %s", value, option.ID)
	}
	options, err := setSessionOption(ctx, s.rpc, s.sessionID, option.ID, value)
	if err != nil {
		return fmt.Errorf("acp session/set_config_option %s=%q: %w", option.ID, value, err)
	}
	if options == nil {
		return fmt.Errorf("acp: agent omitted updated options after setting %s", option.ID)
	}
	s.options = options
	return nil
}
