//     ▄▄ ▄▄ ▄▄  ▄▄▄▄  ▄▄▄▄ ▄▄    ▄▄▄▄▄ ▄▄▄▄
//     ██ ██ ██ ██ ▄▄ ██ ▄▄ ██    ██▄▄  ██▄█▄   Copyright (c) 2026 Julian Storer
//   ▄▄█▀ ▀███▀ ▀███▀ ▀███▀ ██▄▄▄ ██▄▄▄ ██ ██   AGPL-3.0-or-later - see LICENSE

package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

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

// handshake runs initialize + session/new over a freshly-started transport,
// sets the agent's configured options in id order, and returns the agent's
// session id. The client capabilities decline fs + terminal (MVP
// self-contained agent).
func (t *threadSession) handshake(ctx context.Context, tr *transport, options map[string]string) (string, error) {
	ns, err := startSession(ctx, tr, t.conversation.client.workingDir)
	if err != nil {
		return "", err
	}
	for _, id := range slices.Sorted(maps.Keys(options)) {
		if _, err := tr.call(ctx, "session/set_config_option", setConfigOptionParams{
			SessionID: ns.SessionID,
			ConfigID:  id,
			Value:     options[id],
		}); err != nil {
			return "", fmt.Errorf("acp session/set_config_option %s=%q: %w", id, options[id], err)
		}
	}
	return ns.SessionID, nil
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
