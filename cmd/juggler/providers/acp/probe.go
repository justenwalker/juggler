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
	"os/exec"
	"slices"
	"strings"
	"time"
)

// probeTimeout bounds one probeOptions op, from spawn to teardown.
const probeTimeout = 20 * time.Second

// configOption is one session config option an agent offers.
type configOption struct {
	ID           string              `json:"id"`
	Name         string              `json:"name,omitempty"`
	CurrentValue string              `json:"currentValue,omitempty"`
	Options      []configOptionValue `json:"options"`
}

// configOptionValue is one value a configOption can take.
type configOptionValue struct {
	Value string `json:"value"`
	Name  string `json:"name,omitempty"`
}

// rejectedOption is an option the agent refused, with the agent's own message.
type rejectedOption struct {
	ID      string `json:"id"`
	Value   string `json:"value"`
	Message string `json:"message"`
}

// probeResult is the probeOptions op's answer. Options is the agent's list as
// it stood after the last option it accepted; Rejected is set when it refused
// one, and no option after it was sent.
type probeResult struct {
	Options  []configOption  `json:"options"`
	Rejected *rejectedOption `json:"rejected,omitempty"`
}

// setConfigOptionResult is the reply to session/set_config_option.
type setConfigOptionResult struct {
	ConfigOptions json.RawMessage `json:"configOptions,omitempty"`
}

// probeOptions starts the agent described by params (command, args, env, as
// typed in the settings form), asks it which session options it offers with
// params' options applied, and stops it. It never sends a prompt. The agent
// runs in the project directory, or in the server's working directory when no
// project is open, as model listing does.
func (o *operations) probeOptions(ctx context.Context, params map[string]any) (any, error) {
	ac, err := coerceAgentConfig(params)
	if err != nil {
		return nil, fmt.Errorf("acp: invalid agent: %w", err)
	}
	cmd := strings.TrimSpace(ac.Command)
	if cmd == "" {
		return nil, errors.New("acp: no command configured")
	}
	path, err := exec.LookPath(cmd)
	if err != nil {
		return nil, fmt.Errorf("acp: command %q not found on PATH: %w", cmd, err)
	}

	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	cwd := projectDir(o.scope.Root())
	proc, err := spawnAgent(ctx, cwd, resolvedAgent{path: path, args: ac.Args, env: ac.Env})
	if err != nil {
		return nil, err
	}
	tr := newTransport(proc.stdin, proc.stdout, proc.kill, proc.reap)
	tr.start(&probeHandler{tr: tr})
	res, err := probeAgent(ctx, tr, cwd, ac.Options)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("acp: the agent did not answer within %s", probeTimeout)
	}
	if err != nil {
		return nil, err
	}
	return res, nil
}

// probeAgent runs the probe over a started transport and always closes it.
// Options are set in id order, as the turn path sets them. An option the agent
// rejects ends the probe with a result, not an error.
func probeAgent(ctx context.Context, tr *transport, cwd string, options map[string]string) (probeResult, error) {
	defer tr.close()
	ns, err := startSession(ctx, tr, cwd)
	if err != nil {
		return probeResult{}, err
	}
	res := probeResult{Options: decodeConfigOptions(ns.ConfigOptions)}
	for _, id := range slices.Sorted(maps.Keys(options)) {
		raw, err := tr.call(ctx, "session/set_config_option", setConfigOptionParams{
			SessionID: ns.SessionID,
			ConfigID:  id,
			Value:     options[id],
		})
		var re *rpcError
		if errors.As(err, &re) {
			res.Rejected = &rejectedOption{ID: id, Value: options[id], Message: re.Message}
			return res, nil
		}
		if err != nil {
			return probeResult{}, fmt.Errorf("acp session/set_config_option %s=%q: %w", id, options[id], err)
		}
		var reply setConfigOptionResult
		if json.Unmarshal(raw, &reply) == nil && len(reply.ConfigOptions) > 0 && string(reply.ConfigOptions) != "null" {
			res.Options = decodeConfigOptions(reply.ConfigOptions)
		}
	}
	return res, nil
}

// decodeConfigOptions reads an agent's configOptions list leniently: an absent
// or undecodable list is empty, and an entry or value that cannot be read is
// skipped. The result is never nil.
func decodeConfigOptions(raw json.RawMessage) []configOption {
	out := []configOption{}
	var items []json.RawMessage
	if json.Unmarshal(raw, &items) != nil {
		return out
	}
	for _, item := range items {
		var opt configOption
		if json.Unmarshal(item, &opt) != nil || opt.ID == "" {
			continue
		}
		values := []configOptionValue{}
		for _, v := range opt.Options {
			if v.Value != "" {
				values = append(values, v)
			}
		}
		opt.Options = values
		out = append(out, opt)
	}
	return out
}

// probeHandler answers the agent during a probe: it declines every request and
// ignores every notification.
type probeHandler struct {
	tr *transport
}

func (h *probeHandler) handleNotification(string, json.RawMessage) {}

func (h *probeHandler) handleRequest(id json.RawMessage, method string, _ json.RawMessage) {
	_ = h.tr.respondError(id, rpcCodeMethodNotFound, "method not supported while listing options: "+method)
}
