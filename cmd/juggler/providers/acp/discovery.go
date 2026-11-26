//     ▄▄ ▄▄ ▄▄  ▄▄▄▄  ▄▄▄▄ ▄▄    ▄▄▄▄▄ ▄▄▄▄
//     ██ ██ ██ ██ ▄▄ ██ ▄▄ ██    ██▄▄  ██▄█▄   Copyright (c) 2026 Julian Storer
//   ▄▄█▀ ▀███▀ ▀███▀ ▀███▀ ██▄▄▄ ██▄▄▄ ██ ██   AGPL-3.0-or-later - see LICENSE

package acp

import (
	"context"
	"net/url"
	"strings"

	"juggler/cmd/juggler/providers/provider"
)

// A configured agent's original ID remains the choice that uses its defaults.
const modelIDSeparator = "::acp-model::"

func splitModelID(id string) (agent, model string) {
	encodedAgent, encodedModel, found := strings.Cut(id, modelIDSeparator)
	if found {
		agent, agentErr := url.QueryUnescape(encodedAgent)
		model, modelErr := url.QueryUnescape(encodedModel)
		if agentErr == nil && modelErr == nil {
			return agent, model
		}
	}
	return id, ""
}

// ConversationModel keeps an agent's running session when only its model changes.
func ConversationModel(providerID, modelID string) string {
	if providerID == providerName {
		agent, _ := splitModelID(modelID)
		return agent
	}
	return modelID
}

func findOption(options []configOption, category string) configOption {
	for _, option := range options {
		if option.Category == category {
			return option
		}
	}
	for _, option := range options {
		if option.Category == "" && option.ID == category {
			return option
		}
	}
	return configOption{}
}

func modelInfo(id, label string, options []configOption) provider.ModelInfo {
	thinking := findOption(options, "thought_level")
	info := provider.ModelInfo{ID: id, DisplayName: label, FromAPI: true, DefaultThinkingLevel: thinking.CurrentValue}
	for _, value := range thinking.Options {
		info.ThinkingLevels = append(info.ThinkingLevels, value.Value)
	}
	return info
}

func (c *Client) discoverModels(ctx context.Context, name string, config AgentConfig) []provider.ModelInfo {
	models := []provider.ModelInfo{{ID: name, DisplayName: name}}
	agent, err := resolveConfiguredAgent(name, config)
	if err != nil {
		return models
	}
	proc, err := spawnAgent(ctx, c.projectRoot, agent)
	if err != nil {
		return models
	}
	tr := newTransport(proc.stdin, proc.stdout, proc.kill, proc.reap)
	tr.start(&probeHandler{tr: tr})
	defer tr.close()
	id, result, err := configureSession(ctx, tr, c.projectRoot, agent.options)
	if err != nil || result.Rejected != nil {
		return models
	}
	model := findOption(result.Options, "model")
	models[0] = modelInfo(name, name, result.Options)
	for _, value := range model.Options {
		options := result.Options
		if value.Value != model.CurrentValue {
			options, err = setSessionOption(ctx, tr, id, model.ID, value.Value)
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				continue
			}
		}
		label := value.Name
		if label == "" {
			label = value.Value
		}
		models = append(models, modelInfo(url.QueryEscape(name)+modelIDSeparator+url.QueryEscape(value.Value), name+" · "+label, options))
	}
	return models
}
