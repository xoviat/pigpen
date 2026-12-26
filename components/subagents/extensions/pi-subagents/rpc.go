package pi_subagents

// A child runs as `pig --mode rpc`, driven by PiG's rpcclient (coding/rpcclient): the prompt, the steer and the abort
// are RPC commands on the child's stdin/stdout. RPC mode's stdout is the protocol, so the answer is not what the child
// prints — it is the run's last assistant message, read from the events the run emits, with the stop reason that
// decides between an answer, a failed run and a truncated one: the same three cases print mode's writePrintModeResult
// decided with its exit code. The process is stopped once the run settles, as print mode disposed its runtime and
// exited there, and a child that dies on its own reports the exit code the client saw.

import (
	"encoding/json"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/Pi-in-Go/PiG/coding/rpcclient"
)

// The stop reasons writePrintModeResult branched on (ai.StopReason*), as the session persists them.
const (
	stopReasonError   = "error"
	stopReasonAborted = "aborted"
	stopReasonLength  = "length"
)

// truncationNotice is print mode's own line for a response the output limit cut.
const truncationNotice = "Response was truncated: the model reached its output token limit.\n"

// rpcPromptAck is one prompt's acknowledgement, off the calling goroutine so a cancelled call does not wait on a child
// that is slow to answer (the old runner stopped its child at once).
type rpcPromptAck struct {
	disposition rpcclient.PromptDisposition
	err         error
}

// rpcContentBlock is one block of an assistant message: only text blocks are the answer, as in print mode.
type rpcContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// rpcAssistant is the assistant message RPC mode's message_end carries — the object the session persists, so its text
// blocks and stop reason are the ones print mode read out of the run's last message.
type rpcAssistant struct {
	Role         string            `json:"role"`
	StopReason   string            `json:"stopReason"`
	ErrorMessage string            `json:"errorMessage"`
	Content      []rpcContentBlock `json:"content"`
}

// text is every text block concatenated, which is what print mode wrote to stdout for the last message.
func (m rpcAssistant) text() string {
	var b strings.Builder
	for _, block := range m.Content {
		if block.Type == "text" {
			b.WriteString(block.Text)
		}
	}
	return b.String()
}

// childEnvOverrides rebuilds the environment childRequest carries as the overrides rpcclient takes. It starts the
// child from this process's own environment and only adds to it, so every variable childEnv dropped — this host's
// PIG_EXT_* and PIG_HARNESS_* internals — has to be emptied explicitly, and everything it kept re-stated (a request
// that carries no environment at all inherits this process's, where the old runner gave the child an empty one; no
// caller builds such a request).
func childEnvOverrides(reqEnv []string) map[string]string {
	keep := make(map[string]string, len(reqEnv))
	for _, kv := range reqEnv {
		if k, v, ok := strings.Cut(kv, "="); ok {
			keep[k] = v
		}
	}
	overrides := make(map[string]string, len(keep))
	for k, v := range keep {
		overrides[k] = v
	}
	for _, kv := range os.Environ() {
		if k, _, ok := strings.Cut(kv, "="); ok {
			if _, kept := keep[k]; !kept {
				overrides[k] = "" // rpcclient appends overrides after the inherited environment, so an empty value wins
			}
		}
	}
	return overrides
}

// exitCodePattern is the exit the client reports in its process-exit error: "Agent process exited (code=N signal=...)".
var exitCodePattern = regexp.MustCompile(`code=(-?\d+)`)

// rpcExitCode is the exit code the client reports for a child that died, or -1 for one that was signalled — the value
// exec.ExitError.ExitCode() reported for the same death.
func rpcExitCode(err error) int {
	if m := exitCodePattern.FindStringSubmatch(err.Error()); m != nil && m[1] != "null" {
		if code, scanErr := strconv.Atoi(m[1]); scanErr == nil {
			return code
		}
	}
	return -1
}

// rpcSteerer is the childSteerer an rpc child hands over: the client's steer command joins the message to the child's
// running turn, which is what the parent link's steer op used to ask the child's extension to do for it.
type rpcSteerer struct {
	client *rpcclient.RpcClient
}

// Steer queues the message into the child's running turn (its `steer` command).
func (s rpcSteerer) Steer(message string) error {
	_, err := s.client.Steer(message, nil)
	return err
}

// rpcStderr is the child's stderr as the old runner reported it: the last stderrTail bytes, trimmed.
func rpcStderr(parts ...string) string {
	w := &tailWriter{max: stderrTail}
	for _, part := range parts {
		_, _ = w.Write([]byte(part))
	}
	return strings.TrimSpace(w.String())
}

// rpcChild runs one child to the end of its run, or until done closes: then the child is stopped, as the old runner
// stopped its child, and the call reports errCancelled.
func rpcChild(done <-chan struct{}, req childRequest) (childResult, error) {
	client := rpcclient.NewRpcClient(rpcclient.RpcClientOptions{
		CliPath: req.Bin,
		Cwd:     req.Cwd,
		Env:     childEnvOverrides(req.Env),
		Args:    req.Args,
	})

	var mu sync.Mutex
	var last rpcAssistant // the last assistant message the run emitted
	settled := make(chan struct{})
	var settleOnce sync.Once
	unsub := client.OnEvent(func(event rpcclient.JsonAgentSessionEvent) {
		switch event.Type {
		case "message_end":
			var end struct {
				Message rpcAssistant `json:"message"`
			}
			if json.Unmarshal(event.Raw, &end) != nil || end.Message.Role != "assistant" {
				return
			}
			mu.Lock()
			last = end.Message
			mu.Unlock()
		case "agent_settled":
			settleOnce.Do(func() { close(settled) })
		}
	})
	defer unsub()
	snapshot := func() rpcAssistant {
		mu.Lock()
		defer mu.Unlock()
		return last
	}

	if err := client.Start(); err != nil {
		return childResult{}, err
	}
	// The child ending is the failure print mode reported with its exit code: the client joins its streams when the
	// process is gone, and its next command then answers with the exit the child had.
	ended := make(chan struct{})
	go func() {
		client.Wait()
		close(ended)
	}()
	if req.OnSteerer != nil {
		req.OnSteerer(rpcSteerer{client: client})
	}

	ack := make(chan rpcPromptAck, 1)
	go func() {
		disposition, err := client.Prompt(req.Stdin, nil, nil)
		ack <- rpcPromptAck{disposition: disposition, err: err}
	}()

	select {
	case a := <-ack:
		if a.err != nil {
			// print mode: a prompt the session rejects (no model, no credentials, an input handler that failed)
			// printed the error and exited 1.
			client.Stop()
			return childResult{Stderr: rpcStderr(client.GetStderr(), a.err.Error()), Exit: 1}, nil
		}
		if a.disposition == rpcclient.PromptDispositionHandled {
			// an extension command or an input handler consumed the prompt: print mode ran no model, printed
			// nothing and exited successfully.
			client.Stop()
			return childResult{Stderr: rpcStderr(client.GetStderr())}, nil
		}
	case <-ended:
		return rpcDeadResult(client, req, snapshot()), nil
	case <-done:
		client.Stop()
		return rpcCancelledResult(client, req, snapshot()), errCancelled
	}

	select {
	case <-settled:
	case <-ended:
		select {
		case <-settled: // the child settled and then exited, as print mode's child did
		default:
			return rpcDeadResult(client, req, snapshot()), nil
		}
	case <-done:
		client.Stop()
		return rpcCancelledResult(client, req, snapshot()), errCancelled
	}

	// The run settled: take its outcome, then stop the child — print mode disposed its runtime and exited here.
	client.Stop()
	return rpcSettledResult(client, req, snapshot()), nil
}

// rpcSettledResult is a settled run's result: the last assistant message as the answer, or the failure its stop
// reason names, exactly as writePrintModeResult wrote them (the child's own stderr first, the run's error after it).
func rpcSettledResult(client *rpcclient.RpcClient, req childRequest, last rpcAssistant) childResult {
	switch last.StopReason {
	case stopReasonError, stopReasonAborted:
		message := last.ErrorMessage
		if message == "" {
			message = "Request " + last.StopReason
		}
		return childResult{Stderr: rpcStderr(client.GetStderr(), message+"\n"), Exit: 1}
	case stopReasonLength:
		return childResult{Stderr: rpcStderr(client.GetStderr(), truncationNotice), Exit: 1}
	}
	return childResult{Stdout: rpcAnswer(req, last), Stderr: rpcStderr(client.GetStderr()), Exit: 0}
}

// rpcDeadResult is a child that ended before its run settled: its exit code, its stderr and whatever answer it had
// produced, which the old runner kept too (stdout was whatever the child had written when it died).
func rpcDeadResult(client *rpcclient.RpcClient, req childRequest, last rpcAssistant) childResult {
	code := -1
	if _, err := client.GetState(); err != nil { // before Stop: the client reports the exit only while it owns the process
		code = rpcExitCode(err)
	}
	client.Stop()
	return childResult{Stdout: rpcAnswer(req, last), Stderr: rpcStderr(client.GetStderr()), Exit: code}
}

// rpcCancelledResult is a cancelled call's result: the answer so far, as stdout was when a cancelled child stopped
// writing it.
func rpcCancelledResult(client *rpcclient.RpcClient, req childRequest, last rpcAssistant) childResult {
	client.Stop()
	return childResult{Stdout: rpcAnswer(req, last), Stderr: rpcStderr(client.GetStderr())}
}

// rpcAnswer is the child's answer as the old runner's stdout: the last assistant message's text, bounded by the
// original's DEFAULT_MAX_OUTPUT, handed to the fleet views as the output it grew to.
func rpcAnswer(req childRequest, last rpcAssistant) string {
	out := &headWriter{max: outputMaxBytes}
	_, _ = out.Write([]byte(last.text()))
	if req.OnOutput != nil {
		req.OnOutput(out.text())
	}
	return out.text()
}
