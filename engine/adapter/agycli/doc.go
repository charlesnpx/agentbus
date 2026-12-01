// Package agycli adapts Antigravity CLI's (agy) ACP stdio endpoint to the
// agentbus engine.
//
// Model and reasoning effort are selected through ACP session/set_config_option
// (configId "model" and "thought_level") after both session/new and
// session/resume, because agy resets the active model to its default when a new
// process resumes a conversation. Steering uses ACP interrupt-and-continue on
// the same live session: the adapter sends session/cancel, drains the cancelled
// session/prompt response, then sends a follow-up session/prompt carrying the
// steer text.
package agycli
